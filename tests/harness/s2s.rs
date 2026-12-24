//! What a Splunk forwarder sends an S2S receiver: its opening messages and its stream of events.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// A v3 message as a forwarder writes it: big-endian integers, or the little-endian ones it compresses.
pub fn v3(pairs: &[(&str, &str)], little: bool) -> Vec<u8> {
    let int = |n: usize| match little {
        true => (n as u32).to_le_bytes(),
        false => (n as u32).to_be_bytes(),
    };
    let string = |text: &str, body: &mut Vec<u8>| {
        body.extend(int(text.len() + 1));
        body.extend(text.as_bytes());
        body.push(0);
    };
    let mut body = int(pairs.len()).to_vec();
    for (key, value) in pairs {
        string(key, &mut body);
        string(value, &mut body);
    }
    body.extend(int(0));
    string("_raw", &mut body);
    match little {
        // A compressed frame: its size, its zlib stream's size with the NUL after it, the stream, the NUL.
        true => {
            let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
            zlib.write_all(&body).unwrap();
            let zlib = zlib.finish().unwrap();
            let zlen = zlib.len() as u32 + 1;
            [&(zlen + 4).to_be_bytes()[..], &zlen.to_be_bytes(), &zlib, &[0]].concat()
        }
        false => [&(body.len() as u32).to_be_bytes()[..], &body].concat(),
    }
}

/// A v4 stream, as a forwarder encodes it.
#[derive(Default)]
pub struct V4(pub Vec<u8>);

impl V4 {
    pub fn varint(&mut self, mut n: u64) -> &mut V4 {
        while n >= 0x80 {
            self.0.push(n as u8 | 0x80);
            n >>= 7;
        }
        self.0.push(n as u8);
        self
    }

    pub fn string(&mut self, s: &[u8]) -> &mut V4 {
        self.varint(s.len() as u64);
        self.0.extend_from_slice(s);
        self
    }

    pub fn timezone(&mut self) -> &mut V4 {
        self.0.push(0xff);
        self.string(b"N###")
    }

    pub fn channel(&mut self, id: u64, source: &str, host: &str, sourcetype: &str) -> &mut V4 {
        self.0.push(0xfe);
        self.varint(id);
        for s in [source, host, sourcetype, "2"] {
            self.varint(s.len() as u64 + 1);
            self.0.extend_from_slice(s.as_bytes());
        }
        self.varint(0)
    }

    /// A chunk with an event id, time, `_meta` field `env::lab` and index `main`; `done` when it ends its stream.
    pub fn chunk(&mut self, channel: u64, id: u64, raw: &[u8], done: bool) -> &mut V4 {
        self.0.push(0xfc);
        self.varint(channel);
        self.varint(1 | 1 << 2 | 1 << 3 | 1 << 4 | 1 << 5 | (done as u64) << 9);
        self.varint(id);
        self.varint(1_700_000_000);
        self.varint(3);
        self.0.extend([0x07, 3]);
        self.0.extend(b"env");
        self.string(b"lab");
        self.0.extend([0x04, 15]);
        self.0.extend(b"_MetaData:Index");
        self.string(b"main");
        self.0.extend([0x04, 5]);
        self.0.extend(b"_path");
        self.string(b"/var/log/app.log");
        self.string(raw)
    }

    /// The heartbeat a forwarder sends while it waits for acks.
    pub fn heartbeat(&mut self, channel: u64) -> &mut V4 {
        self.0.push(0xfc);
        self.varint(channel);
        self.varint(1 | 1 << 2 | 1 << 3);
        self.varint(0);
        self.varint(1_700_000_000);
        self.varint(1);
        self.0.extend([0x04, 19]);
        self.0.extend(b"MetaData:Sourcetype");
        self.string(b"sourcetype::fwd-hb");
        self.string(b"HB")
    }
}

/// A fake forwarder: the opening a universal forwarder sends, over plain TCP or TLS.
pub struct Forwarder<S: Read + Write> {
    pub stream: S,
}

impl Forwarder<TcpStream> {
    pub fn connect(at: SocketAddr) -> Forwarder<TcpStream> {
        let stream = TcpStream::connect(at).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        Forwarder { stream }
    }
}

impl<S: Read + Write> Forwarder<S> {
    /// The signature and the capabilities message, and the receiver's answer read.
    pub fn open(&mut self, ack: bool, compression: bool) -> String {
        self.open_framed(ack, compression, compression)
    }

    /// [`Forwarder::open`], its capabilities message in a compressed frame when `framed`.
    pub fn open_framed(&mut self, ack: bool, compression: bool, framed: bool) -> String {
        let mut signature = vec![0; 400];
        signature[..25].copy_from_slice(b"--splunk-cooked-mode-v3--");
        signature[128..136].copy_from_slice(b"uf-tests");
        signature[384..388].copy_from_slice(b"8089");
        let capabilities = format!("ack={};compression={}", ack as u8, compression as u8);
        let asks = v3(&[("__s2s_capabilities", &capabilities)], framed);
        self.stream.write_all(&[signature, asks].concat()).unwrap();
        let mut size = [0; 4];
        self.stream.read_exact(&mut size).unwrap();
        let mut answer = vec![0; u32::from_be_bytes(size) as usize];
        self.stream.read_exact(&mut answer).unwrap();
        String::from_utf8_lossy(&answer).into_owned()
    }

    /// The ForwarderInfo message, presenting `token` when given.
    pub fn info(&mut self, token: Option<&str>, compression: bool) {
        let mut pairs = vec![
            ("_raw", "ForwarderInfo build=0 version=10.6.0.5 hostname=uf-tests"),
            ("_MetaData:Index", "_internal"),
            ("MetaData:Sourcetype", "sourcetype::fwdinfo"),
        ];
        if let Some(token) = token {
            pairs.push(("__s2s_token", token));
        }
        pairs.push(("__s2s_eventId", "0"));
        self.send(&v3(&pairs, compression));
    }

    /// Sends `bytes`, as a forwarder does without waiting to hear whether the receiver took what came before.
    pub fn send(&mut self, bytes: &[u8]) {
        // A receiver that refused the connection may have closed it already, which the test reads for itself.
        let _ = self.stream.write_all(bytes);
    }
}

// The free ports the tests hand to leaders and workers, which open them later: the leader's HTTP-01 port only once a
// test orders a certificate that way.
import dgram from 'node:dgram';
import net from 'node:net';

/** Below the ports Linux hands out for port 0 (32768 and up), so nothing that asks the OS for a port is given one of
 * these before it is opened. `tests/harness/port.rs` picks from the same range. */
const FIRST = 20_000;
const END = 32_768;
/** The ports one test process picks from, in turn: far more than its tests hold at a time. */
const EACH = 256;

/** The first port of this test process. Processes that run side by side have an index each. */
const mine =
  FIRST + (Number(process.env.TEST_PARALLEL_INDEX ?? 0) % Math.floor((END - FIRST) / EACH)) * EACH;
/** Where this process starts among its ports: two further on for each second of the clock, faster than tests pick them.
 * So a process started after another picks other ports, for about two minutes. A capture as sent refuses a port whose
 * connections closed less than a minute ago. */
let picked = Math.floor(Date.now() / 500);

/** A port nothing on this host listens on, over TCP or UDP. No other test process picks it, and this one picks
 * `EACH` others before it comes round again. */
export async function freePort(): Promise<number> {
  for (let tries = 0; tries < EACH; tries++) {
    const port = mine + (picked++ % EACH);
    if ((await opens(net.createServer(), port)) && (await opens(dgram.createSocket('udp4'), port)))
      return port;
  }
  throw new Error(`no port is free from ${mine} to ${mine + EACH - 1}`);
}

/** Whether `socket` can open `port`. It is closed again. */
function opens(socket: net.Server | dgram.Socket, port: number): Promise<boolean> {
  return new Promise((resolve) => {
    socket.once('error', () => resolve(false));
    const opened = () => socket.close(() => resolve(true));
    if (socket instanceof net.Server) socket.listen(port, '127.0.0.1', opened);
    else socket.bind(port, '127.0.0.1', opened);
  });
}

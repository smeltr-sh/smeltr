//! A web page the AI agent reads, as text. The leader opens only pages on the sites an administrator lists
//! (`model::Settings::sites`), since the agent writes the address, and an address can carry what the agent has read.
//!
//! ```mermaid
//! flowchart LR
//!   A[the address] -->|on no listed site| X[refused]
//!   A -->|on a listed site| F[fetched]
//!   F -->|redirect| R[refused, naming where it leads]
//!   F -->|HTML| T[turned into text, in a process of its own]
//!   F -->|other text| P[as it is]
//! ```

use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use reqwest::Url;
use reqwest::header::{CONTENT_TYPE, LOCATION, USER_AGENT};

use super::{blocking, outbound};
use crate::core::buffer::allocated_bytes;
use crate::worker::child::runtime_binary;

/// How long a site has to send a whole page.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The most of a page that is read, as the site sends it.
const MAX_PAGE: usize = 2 * 1024 * 1024;

/// The most memory turning a page into text may take.
const MAX_MEMORY: usize = 256 * 1024 * 1024;

/// Set for the process that turns a page into text ([`run_page_child`]).
pub const PAGE_ENV: &str = "SMELTR_WEB_PAGE_CHILD";

/// The most characters on a line of a page's text before it wraps, wide enough to keep a table's row on one line.
const WIDTH: usize = 200;

/// The address `url` names, or why no agent may open it: it is not on one of `sites` or a subdomain of one. Plain
/// HTTP is taken, since a site on the leader's own network may have nothing else.
pub(crate) fn permitted(sites: &[String], url: &str) -> Result<Url, String> {
    let mut parsed = Url::parse(url).map_err(|e| format!("{url:?} is not a URL: {e}"))?;
    let host = parsed.host_str().unwrap_or_default();
    let listed = |site: &String| {
        host.strip_suffix(site.as_str())
            .is_some_and(|sub| sub.is_empty() || sub.ends_with('.'))
    };
    if !sites.iter().any(listed) {
        return Err(format!("{host:?} is not on a site agents may read"));
    }
    if !["http", "https"].contains(&parsed.scheme()) || !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!(
            "{url:?} must be an http:// or https:// address with no user name or password"
        ));
    }
    parsed.set_fragment(None);
    Ok(parsed)
}

/// The text of the page at `url`, which [`permitted`] gave. A redirect is not followed: where it leads is judged when
/// it is asked for.
pub(crate) async fn read(url: Url) -> Result<String, String> {
    let client = outbound::client_over(
        url.scheme() == "https",
        "the site",
        TIMEOUT,
        reqwest::redirect::Policy::none(),
    )?;
    let response = client
        .get(url.clone())
        // Some sites refuse a request that names no client.
        .header(USER_AGENT, "smeltr")
        .send()
        .await
        .map_err(|e| format!("could not reach {url}: {e}"))?;
    let status = response.status();
    let header = |name| response.headers().get(name).and_then(|v| v.to_str().ok());
    if status.is_redirection()
        && let Some(to) = header(LOCATION).and_then(|to| url.join(to).ok())
    {
        return Err(format!("{url} redirects to {to}: ask for that address instead"));
    }
    if !status.is_success() {
        return Err(format!("{url} answered {}", status.as_u16()));
    }
    let kind = header(CONTENT_TYPE).unwrap_or("text/html").to_ascii_lowercase();
    let html = kind.contains("html");
    if !html && !["text/", "json", "xml", "yaml"].iter().any(|text| kind.contains(text)) {
        return Err(format!("{url} is {kind}, which is not text"));
    }
    let body = outbound::read(response, MAX_PAGE)
        .await
        .map_err(|e| format!("{url}: {e}"))?;
    if !html {
        return Ok(String::from_utf8_lossy(&body).into_owned());
    }
    blocking(move || text_apart(&body).map_err(|e| format!("could not read {url} as text: {e}"))).await
}

/// `html` as text, from a process of its own: a small page can be written to take more memory or time than the leader
/// has, and only a separate process can be stopped when it does. One page is turned into text at a time, so many asked
/// for at once take no more memory than one.
fn text_apart(html: &[u8]) -> std::io::Result<String> {
    static TURN: crate::sync::Mutex<()> = crate::sync::Mutex::new(());
    let _turn = TURN.lock();
    let mut child = Command::new(runtime_binary()?)
        .env(PAGE_ENV, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    // A child that ends early leaves this unwritten, and its status says so.
    let _ = child.stdin.take().map(|mut stdin| stdin.write_all(html));
    let answer = child.wait_with_output()?;
    if !answer.status.success() {
        return Err(std::io::Error::other("it takes too much memory or time"));
    }
    String::from_utf8(answer.stdout).map_err(std::io::Error::other)
}

/// The process [`text_apart`] starts: writes the HTML on its input to its output as text, and ends itself once that
/// takes more than [`MAX_MEMORY`] or [`TIMEOUT`].
pub fn run_page_child() -> ! {
    let started = Instant::now();
    std::thread::spawn(move || {
        while allocated_bytes() < MAX_MEMORY && started.elapsed() < TIMEOUT {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::process::exit(1)
    });
    let written = text(std::io::stdin().lock()).map(|text| std::io::stdout().write_all(text.as_bytes()));
    std::process::exit(i32::from(!matches!(written, Ok(Ok(())))))
}

fn text(html: impl std::io::Read) -> Result<String, html2text::Error> {
    html2text::config::plain()
        .no_table_borders()
        .string_from_read(html, WIDTH)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_pages_on_a_listed_site_or_its_subdomains_are_permitted() {
        let sites = ["example.com".to_string(), "wiki".to_string()];
        for url in [
            "https://example.com/",
            "https://docs.EXAMPLE.com/logs?v=2",
            "https://wiki:8443/schemas",
            "http://wiki/schemas",
        ] {
            assert!(permitted(&sites, url).is_ok(), "{url}");
        }
        for url in [
            "ftp://example.com/",
            "http://badexample.com/",
            "https://badexample.com/",
            "https://example.com.evil.net/",
            "https://example.com@evil.net/",
            "https://evil.net/?next=example.com",
            "https://user:key@example.com/",
            "https://10.0.0.5/",
            "file:///etc/passwd",
            "example.com",
        ] {
            assert!(permitted(&sites, url).is_err(), "{url}");
        }
        assert!(permitted(&[], "https://example.com/").is_err());
        let asked = permitted(&sites, "https://example.com/logs#fields").unwrap();
        assert_eq!(asked.as_str(), "https://example.com/logs");
    }

    /// What `read` makes of a site that sends `answer`, and the request the site got. The site is on this host, over
    /// plain HTTP.
    async fn read_from(answer: &'static str) -> (Result<String, String>, String) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let site = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/logs?v=2", site.local_addr().unwrap());
        let served = tokio::spawn(async move {
            let (mut stream, _) = site.accept().await.unwrap();
            let mut asked = Vec::new();
            while !asked.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).await.unwrap();
                asked.push(byte[0]);
            }
            stream.write_all(answer.as_bytes()).await.unwrap();
            String::from_utf8(asked).unwrap()
        });
        (read(url.parse().unwrap()).await, served.await.unwrap())
    }

    #[test]
    fn html_is_read_as_text_with_its_tables_and_links() {
        let page = text(
            &b"<head><title>Logs</title><style>p{}</style></head><script>run()</script><h1>Traffic log</h1>\
               <table><tr><th>Field</th><th>Holds</th></tr><tr><th>src</th><td>The source address</td></tr></table>\
               <p>See <a href='/threat'>threat logs</a>.</p>"[..],
        )
        .unwrap();
        assert!(page.contains("Traffic log"), "{page}");
        let row = page.lines().find(|l| l.starts_with("src")).expect(&page);
        assert!(row.contains("The source address"), "{page}");
        assert!(page.contains("/threat"), "{page}");
        assert!(!page.contains("run()") && !page.contains("p{}"), "{page}");
    }

    /// `outbound::client` allows plain HTTP to this host only.
    #[tokio::test]
    async fn a_page_on_another_host_is_asked_for_over_plain_http() {
        let why = read("http://wiki.invalid/logs".parse().unwrap()).await.unwrap_err();
        assert!(why.starts_with("could not reach") || why.contains("answered"), "{why}");
    }

    #[tokio::test]
    async fn text_that_is_not_html_is_read_as_it_is() {
        let (page, asked) =
            read_from("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"a\": \"<b>\"}")
                .await;
        assert_eq!(page.unwrap(), "{\"a\": \"<b>\"}");
        assert!(asked.starts_with("GET /logs?v=2 HTTP/1.1\r\n"), "{asked}");
        assert!(asked.contains("user-agent: smeltr\r\n"), "{asked}");
    }

    #[tokio::test]
    async fn a_page_that_is_moved_missing_or_not_text_says_so() {
        for (answer, why) in [
            (
                "HTTP/1.1 302 Found\r\nLocation: https://elsewhere.example/x\r\nContent-Length: 0\r\n\r\n",
                "redirects to https://elsewhere.example/x",
            ),
            ("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n", "answered 404"),
            (
                "HTTP/1.1 200 OK\r\nContent-Type: application/pdf\r\nContent-Length: 0\r\n\r\n",
                "application/pdf, which is not text",
            ),
        ] {
            let said = read_from(answer).await.0.unwrap_err();
            assert!(said.contains(why), "{said}");
        }
    }
}

//! `connection` in `source.file` and `sink.file`. The REST tests bring their own server. The others
//! need a real one, S3 or SFTP, described as `[dev.files]` in a file like `connections.toml`:
//! `CLEARPIPE_TEST_FILES=/tmp/s3.toml cargo test -p devx --test remote -- --ignored`

use std::collections::HashMap;
use std::fs;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

mod common;
use common::Job;

// --- REST ---------------------------------------------------------------------------------------

/// What the server was asked, with the headers and the body.
type Asked = Arc<Mutex<Vec<String>>>;

/// Answers `(status and headers, body)` to the path with its query; `calls` counts from 1.
async fn serve(answer: impl Fn(&str, usize) -> (String, String) + Send + Sync + 'static) -> (String, Asked) {
    serve_whole(move |asked, n| answer(asked.split(' ').nth(1).unwrap(), n)).await
}

/// The same, but it answers to the whole request.
async fn serve_whole(answer: impl Fn(&str, usize) -> (String, String) + Send + Sync + 'static) -> (String, Asked) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let asked = Asked::default();
    let (log, answer) = (asked.clone(), Arc::new(answer));
    tokio::spawn(async move {
        loop {
            let Ok((mut c, _)) = listener.accept().await else { break };
            let (log, answer) = (log.clone(), answer.clone());
            tokio::spawn(async move {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    let mut b = [0];
                    if c.read(&mut b).await.unwrap_or(0) == 0 {
                        return;
                    }
                    head.push(b[0]);
                }
                let head = String::from_utf8(head).unwrap();
                let length = head.to_ascii_lowercase().split("content-length: ").nth(1).and_then(|t| t.split("\r\n").next()?.parse().ok());
                let mut sent = vec![0; length.unwrap_or(0)];
                c.read_exact(&mut sent).await.unwrap();
                let head = head + &String::from_utf8(sent).unwrap();
                let n = {
                    let mut l = log.lock().unwrap();
                    l.push(head.clone());
                    l.len()
                };
                let (status, body) = answer(&head, n);
                if status.is_empty() {
                    return; // The line is cut.
                }
                let reply = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = c.write_all(reply.as_bytes()).await;
            });
        }
    });
    (base, asked)
}

fn ok(body: &str) -> (String, String) {
    ("200 OK".to_string(), body.to_string())
}

fn api(base: &str, connection: &str, settings: &str) -> Job {
    let j = Job::new();
    fs::write(j.path().join("connections.toml"), format!("[dev.api]\ntype = \"http\"\nurl = \"{base}/v1\"\n{connection}\n")).unwrap();
    let node = format!("connection = \"api\"\nuri = \"/orders\"\nformat = \"json\"\nrows = \"data\"\ncolumns = {{ id = \"int\" }}\n{settings}");
    j.node("s", "source.file", &node).out("w", "s")
}

#[tokio::test]
async fn an_api_is_asked_with_query_and_secret() {
    let (base, asked) = serve(|_, _| ok(r#"{"data":[{"id":1},{"id":2}]}"#)).await;
    std::env::set_var("REST_TEST_KEY", "s3cret");
    let query = "query = { date = \"${param.biz_date:yyyy-MM-dd}\", q = \"a&b 中\", n = 5 }";
    let j = api(&base, "auth = \"bearer\"\npassword_env = \"REST_TEST_KEY\"\nheaders = { Accept-Version = \"2\" }", query);
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "id\n1\n2\n");
    let head = asked.lock().unwrap()[0].to_ascii_lowercase();
    assert!(head.starts_with("get /v1/orders?date=2026-12-23&q=a%26b+%e4%b8%ad&n=5 http"), "{head}");
    assert!(head.contains("authorization: bearer s3cret") && head.contains("accept-version: 2"), "{head}");
    for (auth, sent) in [
        ("auth = \"basic\"\nuser = \"u\"", "authorization: basic dtpzm2nyzxq="),
        ("auth = \"header\"\nauth_header = \"X-Api-Key\"", "x-api-key: s3cret"),
    ] {
        api(&base, &format!("{auth}\npassword_env = \"REST_TEST_KEY\""), "").run().await.unwrap();
        let head = asked.lock().unwrap().last().unwrap().to_ascii_lowercase();
        assert!(head.contains(sent), "{head}");
    }
    let e = api(&base, "auth = \"bearer\"\npassword_env = \"REST_TEST_NONE\"", "").error().await;
    assert!(e.contains("REST_TEST_NONE is not set"), "{e}");
    let e = api("http://api.example.com", "auth = \"bearer\"\npassword_env = \"REST_TEST_KEY\"", "").error().await;
    assert!(e.contains("not encrypted"), "{e}");
}

/// Three pages of two, two and one row, in every way an API may offer them.
fn paged(path: &str) -> (String, String) {
    let q: HashMap<&str, &str> = path.split_once('?').map_or("", |(_, q)| q).split('&').filter_map(|p| p.split_once('=')).collect();
    let page: usize = ["page", "cursor", "p"].iter().find_map(|k| q.get(k)).map_or(1, |p| p.trim_start_matches('c').parse().unwrap());
    let page = q.get("offset").map_or(page, |o| o.parse::<usize>().unwrap() / 2 + 1);
    let rows = match page {
        1 => r#"{"id":1},{"id":2}"#,
        2 => r#"{"id":3},{"id":4}"#,
        3 => r#"{"id":5}"#,
        _ => "",
    };
    let more = page < 3;
    let next = if more { format!("\"/v1/orders?p={}\"", page + 1) } else { "null".to_string() };
    let cursor = if more { format!("\"c{}\"", page + 1) } else { "\"\"".to_string() };
    let link = if more && path.contains("links") {
        format!("200 OK\r\nLink: </x>; rel=\"prev\", </v1/orders?links=1&p={}>; rel=\"next\"", page + 1)
    } else {
        "200 OK".to_string()
    };
    (link, format!(r#"{{"data":[{rows}],"links":{{"next":{next}}},"cursor":{cursor}}}"#))
}

#[tokio::test]
async fn all_pages_are_read_in_order() {
    let (base, asked) = serve(|p, _| paged(p)).await;
    for (settings, calls) in [
        ("pages = { next = \"links/next\" }", 3),
        ("pages = { next = \"cursor\", param = \"cursor\" }", 3),
        ("pages = { param = \"page\" }", 4),
        ("pages = { param = \"offset\", start = 0, step = 2 }", 4),
        ("query = { links = 1 }", 3), // The Link header needs no settings.
    ] {
        asked.lock().unwrap().clear();
        let j = api(&base, "", settings);
        j.run().await.unwrap_or_else(|e| panic!("{settings}: {e:#}"));
        assert_eq!(j.read("w"), "id\n1\n2\n3\n4\n5\n", "{settings}");
        assert_eq!(asked.lock().unwrap().len(), calls, "{settings}");
    }
}

#[tokio::test]
async fn pages_that_would_lose_rows_are_noticed() {
    let (base, _) = serve(|_, _| ok(r#"{"data":[{"id":1}],"next":"/v1/orders","other":"https://other.example/x"}"#)).await;
    for (settings, why) in [
        ("pages = { param = \"pg\" }", "SAME_PAGE_AGAIN"),
        ("pages = { next = \"next\" }", "ENDLESS_PAGES"),
        ("pages = { next = \"other\" }", "on another server, 'https://other.example'"),
        ("pages = { next = \"data\" }", "not an address"),
        ("pages = { next = \"next\" }\nquery = { a = [1] }", "'query.a' must be"),
    ] {
        let e = api(&base, "", settings).error().await;
        assert!(e.contains(why), "{settings}: {e}");
    }
    let done = api(&base, "", "pages = { next = \"nxt\" }").run().await.unwrap();
    assert!(done.warnings.iter().any(|w| w.contains("only one page was read")), "{:?}", done.warnings);
}

#[tokio::test]
async fn an_api_that_fails_is_asked_again_only_when_that_may_help() {
    let busy = |_: &str, n: usize| match n {
        1 => ("429 Too Many Requests\r\nRetry-After: 0".to_string(), String::new()),
        2 => ("503 Service Unavailable\r\nRetry-After: 0".to_string(), String::new()),
        _ => ok(r#"{"data":[{"id":7}]}"#),
    };
    let (base, asked) = serve(busy).await;
    let j = api(&base, "", "");
    j.run().await.unwrap();
    assert_eq!((j.read("w").as_str(), asked.lock().unwrap().len()), ("id\n7\n", 3));

    let (base, asked) = serve(|_, _| ("401 Unauthorized".to_string(), "bad key".to_string())).await;
    let e = api(&base, "", "query = { hkid = \"A123\" }").error().await;
    assert!(e.contains("401") && e.contains("bad key") && !e.contains("A123"), "{e}");
    assert_eq!(asked.lock().unwrap().len(), 1);

    let (other, reached) = serve(|_, _| ok("{}")).await;
    let to = other.clone();
    let (base, _) = serve(move |_, _| (format!("302 Found\r\nLocation: {to}/x"), String::new())).await;
    let e = api(&base, "", "").error().await;
    assert!(e.contains("sends the request on"), "{e}");
    assert!(reached.lock().unwrap().is_empty(), "a secret must not follow to another server");
}

#[tokio::test]
async fn a_connection_must_fit_the_node() {
    let j = |files: &str, node: &str| {
        let j = Job::new().csv("c", "id = \"int\"", "id\n1\n");
        fs::write(j.path().join("connections.toml"), files).unwrap();
        j.node("s", "source.file", node).out("w", "s")
    };
    let api = "[dev.api]\ntype = \"http\"\nurl = \"http://localhost:1\"\n[dev.db]\ntype = \"postgres\"\nhost = \"h\"\ndatabase = \"d\"\nuser = \"u\"\n";
    for (node, why) in [
        ("connection = \"x\"\nuri = \"a.csv\"", "no connection 'x' of type s3, sftp or http for this environment; it has: [api]"),
        ("connection = \"db\"\nuri = \"a.csv\"", "is a database"),
        ("uri = \"s3://b/a.csv\"", "describe the server in connections.toml"),
        ("uri = \"a.csv\"\nquery = { a = 1 }", "name one in 'connection'"),
        ("uri = \"a.csv\"\nconection = \"api\"", "unknown setting 'conection'"),
        ("connection = \"api\"\nuri = \"a.csv\"\npages = { param = \"p\" }", "needs format = \"json\""),
        ("connection = \"api\"\nuri = \"a\"\nformat = \"json\"\nbody = \"<a/>\"\nsoap = \"a\"\ncolumns = { id = \"int\" }", "set format = \"xml\""),
    ] {
        let e = j(api, node).error().await;
        assert!(e.contains(why), "{node}: {e}");
    }
    let e = Job::new().node("s", "source.db", "connection = \"api\"\ntable = \"t\"");
    fs::write(e.path().join("connections.toml"), api).unwrap();
    assert!(e.out("w", "s").error().await.contains("holds files"));
    let w = j(api, "uri = \"x\"\nformat = \"csv\"");
    let w = Job { body: String::new(), ..w }.csv("c", "id = \"int\"", "id\n1\n").node("o", "sink.file", "input = \"c\"\nconnection = \"api\"\nuri = \"a.csv\"");
    assert!(w.error().await.contains("takes no files"));
}

// --- OAuth2 -------------------------------------------------------------------------------------

const CLIENT: &str = "auth = \"oauth2\"\nuser = \"my id\"\npassword_env = \"OAUTH_TEST_KEY\"";
/// `my id` and `s3cret/+key`, each coded as in a form.
const IN_HEADER: &str = "authorization: basic bxkrawq6cznjcmv0jtjgjtjca2v5";

/// Gives tokens `token-1`, `token-2` … at `/token`, and rows to who has the newest one.
async fn guarded(life: &'static str, only_in_body: bool) -> (String, Asked) {
    let given = Mutex::new(0);
    serve_whole(move |asked, _| {
        let mut given = given.lock().unwrap();
        if asked.starts_with("POST /token ") {
            let in_header = asked.to_ascii_lowercase().contains(IN_HEADER);
            let in_body = asked.contains("client_id=my+id&client_secret=s3cret%2F%2Bkey");
            if if only_in_body { !in_body } else { !in_header } {
                return ("401 Unauthorized".into(), r#"{"error":"invalid_client","error_description":"who is s3cret/+key?"}"#.into());
            }
            *given += 1;
            return ok(&format!(r#"{{"access_token":"token-{given}","token_type":"Bearer"{life}}}"#));
        }
        match asked.contains(&format!("authorization: Bearer token-{given}\r\n")) {
            true => ok(r#"{"data":[{"id":1}]}"#),
            false => ("401 Unauthorized".into(), format!("bad: {asked}")),
        }
    })
    .await
}

fn with_token(base: &str, more: &str, settings: &str) -> Job {
    std::env::set_var("OAUTH_TEST_KEY", "s3cret/+key");
    api(base, &format!("{CLIENT}\ntoken_url = \"{base}/token\"\n{more}"), settings)
}

/// The paths that were asked for.
fn paths(asked: &Asked) -> Vec<String> {
    asked.lock().unwrap().iter().map(|a| path_of(a)).collect()
}

#[tokio::test]
async fn a_token_is_bought_once_and_used_until_it_runs_out() {
    let (base, asked) = guarded(r#","expires_in":3600"#, false).await;
    let j = with_token(&base, "scope = \"a.read b\"", "");
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "id\n1\n");
    j.run().await.unwrap();
    assert_eq!(paths(&asked), ["/token", "/v1/orders", "/v1/orders"]);
    let first = asked.lock().unwrap()[0].clone();
    assert!(first.ends_with("\r\n\r\ngrant_type=client_credentials&scope=a.read+b"), "{first}");
    assert!(first.to_ascii_lowercase().contains("content-type: application/x-www-form-urlencoded"), "{first}");
    // Another scope is another token.
    with_token(&base, "scope = \"a.read\"", "").run().await.unwrap();
    assert_eq!(paths(&asked)[3..], ["/token", "/v1/orders"]);

    // As text, as some servers write it. Half of such a short life is used.
    let (base, asked) = guarded(r#","expires_in":"2""#, false).await;
    let j = with_token(&base, "", "");
    j.run().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    j.run().await.unwrap();
    assert_eq!(paths(&asked), ["/token", "/v1/orders", "/token", "/v1/orders"]);
}

#[tokio::test]
async fn a_server_may_want_the_secret_in_the_body() {
    let (base, asked) = guarded("", true).await;
    with_token(&base, "", "").run().await.unwrap();
    assert_eq!(paths(&asked), ["/token", "/token", "/v1/orders"]);
    assert!(!asked.lock().unwrap()[1].to_ascii_lowercase().contains("authorization:"), "only one way at a time");
    // The next time it is known.
    let server = ir::load_file_servers(with_token(&base, "", "").path(), "dev").unwrap().remove("api").unwrap();
    // Trying the connection asks for a new token, because the old one says nothing about the secret.
    connectors::remote::Remote::connect(&server).await.unwrap().reach().await.unwrap();
    assert_eq!(paths(&asked)[3..], ["/token", "/v1"]);
}

#[tokio::test]
async fn a_token_that_is_no_longer_taken_is_replaced_once() {
    // It is taken back after the first row.
    let (base, asked) = serve_whole(|a, n| match (a.starts_with("POST /token "), n) {
        (true, _) => ok(&format!(r#"{{"access_token":"token-{n}","expires_in":3600}}"#)),
        (_, 2) => ok(r#"{"data":[{"id":1}],"next":"/v1/orders?p=2"}"#),
        _ if a.contains("token-1") => ("401 Unauthorized".into(), String::new()),
        _ => ok(r#"{"data":[{"id":2}]}"#),
    })
    .await;
    let j = with_token(&base, "", "pages = { next = \"next\" }");
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "id\n1\n2\n");
    assert_eq!(paths(&asked), ["/token", "/v1/orders", "/v1/orders?p=2", "/token", "/v1/orders?p=2"]);

    // Never taken: it does not go on for ever, and the message does not repeat the token.
    let (base, asked) = serve_whole(|a, _| if a.starts_with("POST /token ") { ok(r#"{"access_token":"very-secret-token"}"#) } else { ("401 Unauthorized".into(), format!("bad {a}")) }).await;
    let e = with_token(&base, "", "").error().await;
    assert!(e.contains("the token is not accepted") && e.contains("***") && !e.contains("very-secret"), "{e}");
    assert_eq!(paths(&asked), ["/token", "/v1/orders", "/token", "/v1/orders"]);
    let e = with_token(&base, "", "format = \"xml\"\nsoap = \"a\"\nbody = \"<a/>\"").body.replace("format = \"json\"\n", "");
    let j = Job { body: e, ..with_token(&base, "", "") };
    let e = j.error().await;
    assert!(e.contains("the token is not accepted") && !e.contains("very-secret"), "{e}");
}

#[tokio::test]
async fn without_a_token_nothing_is_asked() {
    let deny = |status: &'static str, body: &'static str| serve(move |_, _| (status.to_string(), body.to_string()));
    for (status, body, why, asks) in [
        ("401 Unauthorized", r#"{"error":"invalid_client","error_description":"not s3cret/+key"}"#, "401 Unauthorized (check 'user', the secret and 'scope' of the connection): invalid_client: not ***", 2),
        ("400 Bad Request", r#"{"error":"invalid_scope"}"#, "invalid_scope", 1),
        ("404 Not Found", "<html>s3cret/+key</html>", "404 Not Found: it does not say why", 1),
        ("200 OK", r#"{"id_token":"very-secret"}"#, "has no 'access_token'", 1),
        ("302 Found\r\nLocation: /login", "", "sends the request on", 10),
    ] {
        let (base, asked) = deny(status, body).await;
        let e = with_token(&base, "", "").error().await;
        assert!(e.contains(&format!("TOKEN_REFUSED: {base}/token gives no token")) && e.contains(why), "{e}");
        assert!(!e.contains("s3cret") && !e.contains("very-secret"), "{e}");
        assert_eq!(asked.lock().unwrap().len(), asks, "{status}");
    }
    // The first way is refused for the secret, the second is not known there.
    let (base, _) = serve_whole(|a, _| match a.to_ascii_lowercase().contains("authorization:") {
        true => ("401 Unauthorized".into(), r#"{"error":"invalid_client"}"#.into()),
        false => ("400 Bad Request".into(), r#"{"error":"invalid_request"}"#.into()),
    })
    .await;
    assert!(with_token(&base, "", "").error().await.contains("invalid_client"));

    let (base, asked) = serve(|_, n| match n {
        1 => ("503 Service Unavailable\r\nRetry-After: 0".into(), String::new()),
        2 => ok(r#"{"access_token":"t"}"#),
        _ => ok(r#"{"data":[{"id":1}]}"#),
    })
    .await;
    with_token(&base, "", "").run().await.unwrap();
    assert_eq!(asked.lock().unwrap().len(), 3);
    let (base, asked) = serve(|_, _| ("503 Service Unavailable\r\nRetry-After: 0".into(), String::new())).await;
    let e = with_token(&base, "", "").error().await;
    assert!(e.contains("NO_TOKEN: ") && asked.lock().unwrap().len() == 5, "{e}");
    let e = api(&base, &format!("{CLIENT}\ntoken_url = \"http://login.example.com/token\""), "").error().await;
    assert!(e.contains("'http://login.example.com/token' is not encrypted"), "{e}");
}

#[tokio::test]
async fn many_questions_share_a_token() {
    let (base, asked) = guarded("", false).await;
    let rows: String = (0..30).map(|i| format!("{i}\n")).collect();
    let j = Job::new().csv("c", "id = \"int\"", &format!("id\n{rows}"));
    with_token(&base, "", "");
    fs::write(j.path().join("connections.toml"), format!("[dev.api]\ntype = \"http\"\nurl = \"{base}/v1\"\n{CLIENT}\ntoken_url = \"{base}/token\"\n")).unwrap();
    let j = j.node("s", "source.file", "input = \"c\"\nconnection = \"api\"\nuri = \"/x/${row.id}\"\nformat = \"json\"\nrows = \"data\"\ncolumns = { id = \"int\" }").out("w", "s");
    j.run().await.unwrap();
    let paths = paths(&asked);
    assert_eq!((paths.len(), paths.iter().filter(|p| *p == "/token").count()), (31, 1), "{paths:?}");
}

#[tokio::test]
async fn rows_are_sent_once_when_the_token_runs_out() {
    // The second token is needed from the second row on.
    let (base, asked) = serve_whole(|a, n| match a.starts_with("POST /token ") {
        true => ok(&format!(r#"{{"access_token":"token-{n}"}}"#)),
        false if n > 2 && a.contains("token-1") => ("401 Unauthorized".into(), String::new()),
        false => ok("{}"),
    })
    .await;
    let connect = |j: &Job, base: &str| fs::write(j.path().join("connections.toml"), format!("[dev.core]\ntype = \"http\"\nurl = \"{base}/v1\"\n{CLIENT}\ntoken_url = \"{base}/token\"\n")).unwrap();
    with_token(&base, "", "");
    let j = sending(&base, "T1,1.00,a\nT2,2.00,b\nT3,3.00,c\n", PAY);
    connect(&j, &base);
    j.run().await.unwrap();
    let refs: Vec<String> = bodies(&asked).iter().map(|b| b.chars().skip(9).take(2).collect()).collect();
    assert_eq!(refs, ["e=", "T1", "T2", "e=", "T2", "T3"]);
    assert_eq!((states(&j).sent, states(&j).unknown.len()), (3, 0));

    // No token: the row was certainly not sent, so nobody has to ask about it.
    let (base, _) = serve(|_, _| ("401 Unauthorized".into(), String::new())).await;
    let j = sending(&base, "T1,1.00,a\n", PAY);
    connect(&j, &base);
    assert!(j.error().await.contains("TOKEN_REFUSED"));
    assert_eq!((states(&j).unknown.len(), keys(&states(&j).refused).as_str()), (0, "T1"));
}

// --- SOAP ---------------------------------------------------------------------------------------

const RATES: &str = "<m:GetRatesResponse xmlns:m=\"urn:bank\"><m:rate ccy=\"USD\"><m:value>7.8000</m:value></m:rate><m:rate ccy=\"JPY\"><m:value>0.0520</m:value></m:rate></m:GetRatesResponse>";

fn in_soap(space: &str, body: &str) -> String {
    format!("<?xml version=\"1.0\"?>\n<s:Envelope xmlns:s=\"{space}\"><s:Header><t:Trace xmlns:t=\"urn:t\">1</t:Trace></s:Header><s:Body>{body}</s:Body></s:Envelope>")
}

fn rates(base: &str, settings: &str) -> Job {
    let j = Job::new();
    std::env::set_var("SOAP_TEST_KEY", "s3cret");
    let connection = format!("[dev.core]\ntype = \"http\"\nurl = \"{base}\"\nauth = \"basic\"\nuser = \"u\"\npassword_env = \"SOAP_TEST_KEY\"\n");
    fs::write(j.path().join("connections.toml"), connection).unwrap();
    let node = format!("connection = \"core\"\nuri = \"/Rates.asmx\"\nformat = \"xml\"\nrows = \"GetRatesResponse/rate\"\ncolumns = {{ ccy = \"string! at @ccy\", rate = \"decimal(9, 4)! at value\" }}\n{settings}");
    j.node("s", "source.file", &node).out("w", "s")
}

const ASK: &str = "soap = \"urn:bank/GetRates\"\nbody = \"\"\"\n<?xml version='1.0'?>\n<GetRates xmlns='urn:bank'><day>${param.biz_date:yyyy-MM-dd}</day></GetRates>\n\"\"\"";

#[tokio::test]
async fn a_soap_service_is_asked() {
    let (base, asked) = serve(|_, _| ok(&in_soap(ir::SOAP_11, RATES))).await;
    let j = rates(&base, ASK);
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "ccy,rate\nUSD,7.8000\nJPY,0.0520\n");
    let sent = asked.lock().unwrap()[0].clone();
    let (head, body) = sent.split_once("\r\n\r\n").unwrap();
    let head = head.to_ascii_lowercase();
    assert!(head.starts_with("post /rates.asmx http") && head.contains("soapaction: \"urn:bank/getrates\""), "{head}");
    assert!(head.contains("content-type: text/xml;charset=utf-8") && head.contains("authorization: basic dtpzm2nyzxq="), "{head}");
    let want = "<soap:Body><GetRates xmlns='urn:bank'><day>2026-12-23</day></GetRates></soap:Body></soap:Envelope>";
    assert!(body.ends_with(want) && body.matches("<?xml").count() == 1, "{body}");
    assert!(body.contains(ir::SOAP_11));

    // A whole envelope says its own version.
    let (base, asked) = serve(|_, _| ok(&in_soap(ir::SOAP_12, RATES))).await;
    let whole = format!("<e:Envelope xmlns:e='{}'><e:Header/><e:Body><GetRates/></e:Body></e:Envelope>", ir::SOAP_12);
    let j = rates(&base, &format!("soap = \"urn:a\"\nbody = \"{whole}\""));
    j.run().await.unwrap();
    assert!(j.read("w").contains("JPY,0.0520"));
    let sent = asked.lock().unwrap()[0].clone();
    assert!(sent.contains("content-type: application/soap+xml;charset=utf-8;action=\"urn:a\"") && sent.ends_with(&whole), "{sent}");
    assert!(!sent.to_ascii_lowercase().contains("soapaction"), "{sent}");
}

#[tokio::test]
async fn a_value_cannot_change_the_request() {
    let (base, asked) = serve(|_, _| ok(&in_soap(ir::SOAP_11, RATES))).await;
    std::env::set_var("SOAP_TEST_TEXT", "a</who>&\"b\\");
    let j = rates(&base, "soap = \"\"\nbody = \"<GetRates><who>${secret.SOAP_TEST_TEXT}</who></GetRates>\"");
    j.run().await.unwrap();
    assert!(asked.lock().unwrap()[0].contains("<who>a&lt;/who&gt;&amp;&quot;b\\</who>"));

    let (base, asked) = serve(|_, _| ok(r#"{"data":[{"id":1}]}"#)).await;
    let j = api(&base, "", "body = '{\"who\": \"${secret.SOAP_TEST_TEXT}\"}'");
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "id\n1\n");
    let sent = asked.lock().unwrap()[0].clone();
    assert!(sent.starts_with("POST ") && sent.contains("content-type: application/json") && sent.ends_with(r#"{"who": "a</who>&\"b\\"}"#), "{sent}");
}

#[tokio::test]
async fn a_soap_answer_that_is_not_one_stops_the_run() {
    let fault = in_soap(ir::SOAP_11, "<s:Fault><faultcode>s:Client</faultcode><faultstring>no rates for this day</faultstring></s:Fault>");
    let link = "200 OK\r\nLink: </next>; rel=\"next\"";
    for (status, body, why, calls) in [
        ("500 Internal Server Error", fault.clone(), "SOAP_FAULT: the service refuses the request: s:Client: no rates for this day", 1),
        ("200 OK", fault, "SOAP_FAULT", 1),
        ("200 OK", "<html>Sign in</html>".to_string(), "NOT_SOAP: the answer cannot be read as SOAP (there is no envelope): <html>Sign in", 1),
        ("200 OK", in_soap(ir::SOAP_11, ""), "the envelope of the answer is empty", 1),
        ("200 OK", format!("<!DOCTYPE a [<!ENTITY e SYSTEM \"file:///etc/passwd\">]>{}", in_soap(ir::SOAP_11, RATES)), "DOCTYPE", 1),
        // It may have done something already.
        ("502 Bad Gateway", String::new(), "502", 1),
        ("302 Found\r\nLocation: /elsewhere", String::new(), "sends the request on", 2),
        (link, in_soap(ir::SOAP_11, RATES), "more pages", 1),
    ] {
        let (base, asked) = serve(move |path, _| if path == "/elsewhere" { ok("") } else { (status.to_string(), body.clone()) }).await;
        let e = rates(&base, ASK).error().await;
        assert!(e.contains(why), "{status}: {e}");
        assert_eq!(asked.lock().unwrap().len(), calls, "{status}");
    }
    // Too busy to have begun.
    let (base, asked) = serve(|_, n| if n == 1 { ("503 Busy".into(), String::new()) } else { ok(&in_soap(ir::SOAP_11, RATES)) }).await;
    rates(&base, ASK).run().await.unwrap();
    assert_eq!(asked.lock().unwrap().len(), 2);
    let e = rates(&base, "soap = \"\"\nbody = \"<a><b></a>\"").error().await;
    assert!(e.contains("'body' cannot be sent"), "{e}");
}

// --- A question for each row --------------------------------------------------------------------

/// Rows in `c`, a question about each to `/v1`, and the answers in `w`.
fn asking(base: &str, rows: &str, node: &str) -> Job {
    let j = Job::new().csv("c", "cust = \"string?\"\nday = \"date?\"\nn = \"int\"", &format!("cust,day,n\n{rows}"));
    fs::write(j.path().join("connections.toml"), format!("[dev.api]\ntype = \"http\"\nurl = \"{base}/v1\"\n")).unwrap();
    j.node("s", "source.file", &format!("connection = \"api\"\ninput = \"c\"\n{node}")).out("w", "s")
}

const RATING: &str = "uri = \"/cust/${row.cust}/rating\"\nformat = \"json\"\ncolumns = { cust = \"string!\", grade = \"string\" }";

fn path_of(asked: &str) -> String {
    asked.split(' ').nth(1).unwrap().to_string()
}

#[tokio::test]
async fn each_different_row_is_asked_about_once_and_in_order() {
    let grade = |p: &str, _: usize| {
        // The first question takes longest.
        std::thread::sleep(std::time::Duration::from_millis(if p.contains("/B/") { 300 } else { 5 }));
        match p.split('/').nth(3).unwrap() {
            "none" => ("404 Not Found".to_string(), "no such customer".to_string()),
            "many" => ok("[\n {\"grade\": \"X\"},\n {\"grade\": \"Y\"}\n]"),
            c => ok(&format!("{{\"grade\": \"g-{c}\"}}")),
        }
    };
    let (base, asked) = serve(grade).await;
    let j = asking(&base, "B,,1\nA,,1\nB,,2\nnone,,1\n,,1\na/../b?x=1 中,,1\nmany,,1\nA,,3\n", RATING);
    let done = j.run().await.unwrap();
    assert_eq!(j.read("w"), "cust,grade\nB,g-B\nA,g-A\na/../b?x=1 中,g-a%2F..%2Fb%3Fx%3D1%20%E4%B8%AD\nmany,X\nmany,Y\n");
    let mut paths: Vec<String> = asked.lock().unwrap().iter().map(|a| path_of(a)).collect();
    paths.sort();
    assert_eq!(paths, ["/v1/cust/A/rating", "/v1/cust/B/rating", "/v1/cust/a%2F..%2Fb%3Fx%3D1%20%E4%B8%AD/rating", "/v1/cust/many/rating", "/v1/cust/none/rating"]);
    let told = done.warnings.join("\n");
    assert!(told.contains("1 rows were not asked about, because cust is empty") && told.contains("nothing about 1 of 5 questions (404)"), "{told}");

    // Nothing to ask and no answer are not errors, and the columns are there.
    let (soap, _) = serve(|_, _| ok(&in_soap(ir::SOAP_11, "<GetRatesResponse/>"))).await;
    let rates = "uri = \"/R/${row.cust}\"\nformat = \"xml\"\nrows = \"GetRatesResponse/rate\"\nsoap = \"\"\nbody = \"<a/>\"\ncolumns = { cust = \"string!\", grade = \"string\" }";
    for (base, rows, node) in [(&base, "", RATING), (&base, "none,,1\n", RATING), (&soap, "", rates), (&soap, "A,,1\n", rates)] {
        let j = asking(base, rows, node);
        j.run().await.unwrap();
        assert_eq!(j.read("w"), "cust,grade\n");
    }
    let (base, _) = serve(|_, _| ok("{}")).await;
    let j = asking(&base, "A,,1\n", &RATING.replace("format", "rows = \"data/list\"\nformat"));
    let told = j.run().await.unwrap().warnings.join("\n");
    assert!(j.read("w") == "cust,grade\n" && told.contains("none of the answers has anything at 'data/list'"), "{told}");
}

#[tokio::test]
async fn questions_with_a_body_and_answers_that_need_rows() {
    let (base, asked) = serve(|_, n| match n {
        // Asking changes nothing, so it is asked again even after this.
        1 => ("502 Bad Gateway".into(), String::new()),
        2 => ("429 Too Many Requests\r\nRetry-After: 0".into(), String::new()),
        _ => ok(r#"{"data":{"lines":[{"amt":1.10},{"amt":2.25}]}}"#),
    })
    .await;
    let node = "uri = \"/q\"\nformat = \"json\"\nrows = \"data/lines\"\nbody = '{\"c\": \"${row.cust}\", \"d\": \"${row.day}\", \"n\": ${row.n}, \"on\": \"${param.biz_date:yyyyMMdd}\"}'\ncolumns = { cust = \"string!\", day = \"date!\", n = \"int!\", amt = \"decimal(9, 2)!\" }";
    let j = asking(&base, "\"a\"\"b\\\",2026-01-31,7\n", node);
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "cust,day,n,amt\n\"a\"\"b\\\",2026-01-31,7,1.10\n\"a\"\"b\\\",2026-01-31,7,2.25\n");
    let asked = asked.lock().unwrap();
    assert!(asked.len() == 3 && asked[2].ends_with(r#"{"c": "a\"b\\", "d": "2026-01-31", "n": 7, "on": "20261223"}"#), "{asked:?}");
}

#[tokio::test]
async fn soap_questions_and_pages_for_each_row() {
    let (base, _) = serve(|_, _| ok(&in_soap(ir::SOAP_11, RATES))).await;
    let node = "uri = \"/R\"\nformat = \"xml\"\nrows = \"GetRatesResponse/rate\"\nsoap = \"urn:r\"\nbody = \"<GetRates><c>${row.cust}</c></GetRates>\"\ncolumns = { cust = \"string!\", ccy = \"string! at @ccy\", rate = \"decimal(9, 4)! at value\" }";
    for (rows, want) in [("A&B,,1\n", "A&B,USD,7.8000\nA&B,JPY,0.0520\n"), ("A,,1\nB,,1\n", "A,USD,7.8000\nA,JPY,0.0520\nB,USD,7.8000\nB,JPY,0.0520\n")] {
        let j = asking(&base, rows, node);
        j.run().await.unwrap();
        assert_eq!(j.read("w"), format!("cust,ccy,rate\n{want}"));
    }
    let (base, _) = serve(|p, _| paged(p)).await;
    let node = "uri = \"/orders\"\nquery = { cust = \"${row.cust}\" }\npages = { next = \"links/next\" }\nformat = \"json\"\nrows = \"data\"\ncolumns = { cust = \"string!\", id = \"int!\" }";
    let j = asking(&base, "A&x=1,,1\nB,,1\n", node);
    j.run().await.unwrap();
    assert_eq!(j.read("w").lines().skip(1).map(|l| l.rsplit(',').next().unwrap()).collect::<String>(), "1234512345");
}

#[tokio::test]
async fn a_question_that_fails_stops_the_run() {
    for (reply, why) in [
        (("400 Bad Request".to_string(), "what?".to_string()), "asking about cust=A: "),
        (ok("<html>"), "JSON_PARSE_ERROR"),
        (ok("{\"a\":1} {\"a\":2}"), "JSON_PARSE_ERROR"),
    ] {
        let (base, _) = serve(move |_, _| reply.clone()).await;
        let e = asking(&base, "A,,1\n", RATING).error().await;
        assert!(e.contains(why), "{e}");
    }
    let (base, asked) = serve(|_, _| ok("{}")).await;
    let e = asking(&base, "..,,1\n", RATING).error().await;
    assert!(e.contains("leads to another place") && asked.lock().unwrap().is_empty(), "{e}");
    for (node, why) in [
        (RATING.replace("cust = \"string!\", ", ""), "add cust to [columns]"),
        (RATING.replace("${row.cust}", "x"), "must have a column of it"),
        (RATING.replace("${row.cust}", "${row.who}").replace("cust = \"s", "who = \"s"), "'c' has no column 'who'"),
        (RATING.replace("${row.cust}", "${row.cust:x}"), "nothing can follow the name"),
        (RATING.replace("json", "csv").replace("columns", "schema"), "unknown setting 'input'"),
    ] {
        let e = asking(&base, "A,,1\n", &node).error().await;
        assert!(e.contains(why), "{node}: {e}");
    }
}

// --- Rows for another system --------------------------------------------------------------------

const PAY: &str = "uri = \"/pay\"\nkeys = [\"id\"]\nbody = '{\"ref\": \"${row.id}\", \"amt\": ${row.amt}, \"memo\": \"${row.memo}\"}'";

/// Rows in `c`, which go to `/v1` and to the file `w`.
fn sending(base: &str, rows: &str, node: &str) -> Job {
    let j = Job::new().csv("c", "id = \"string?\"\namt = \"decimal(9, 2)\"\nmemo = \"string?\"", &format!("id,amt,memo\n{rows}"));
    fs::write(j.path().join("connections.toml"), format!("[dev.core]\ntype = \"http\"\nurl = \"{base}/v1\"\n")).unwrap();
    j.node("p", "sink.file", &format!("connection = \"core\"\ninput = \"c\"\n{node}")).out("w", "c")
}

fn now(j: &Job, rows: &str) {
    fs::write(j.path().join("c.in"), format!("id,amt,memo\n{rows}")).unwrap();
}

fn bodies(asked: &Asked) -> Vec<String> {
    asked.lock().unwrap().iter().map(|a| a.split_once("\r\n\r\n").unwrap().1.to_string()).collect()
}

fn number_of(asked: &str) -> String {
    asked.split("idempotency-key: ").nth(1).unwrap().split("\r\n").next().unwrap().to_string()
}

fn states(j: &Job) -> engine::SentTo {
    let (_, resolved) = j.build().unwrap();
    engine::list_sent(&resolved.state_dir).unwrap().remove(0)
}

fn keys(rows: &[engine::SentRow]) -> String {
    rows.iter().map(|r| r.key.as_str()).collect::<Vec<_>>().join(" ")
}

#[tokio::test]
async fn rows_are_sent_once_and_in_order() {
    let (base, asked) = serve(|_, _| ("201 Created".into(), "{}".into())).await;
    let j = sending(&base, "T2,10.50,a\"b\nT1,7.00,\n", PAY);
    let done = j.run().await.unwrap();
    assert_eq!(bodies(&asked), [r#"{"ref": "T2", "amt": 10.50, "memo": "a\"b"}"#, r#"{"ref": "T1", "amt": 7.00, "memo": null}"#]);
    let p = done.sinks.iter().find(|s| s.stage_id == "p").unwrap();
    assert_eq!((p.rows, p.method.as_deref()), (2, Some("2 rows sent")));
    let first = number_of(&asked.lock().unwrap()[0]);

    // The same rows and a new one: only that is sent.
    now(&j, "T2,10.50,a\"b\nT3,1.00,x\nT1,7.00,\n");
    let done = j.run().await.unwrap();
    assert_eq!(done.sinks.iter().find(|s| s.stage_id == "p").unwrap().method.as_deref(), Some("1 rows sent, 2 were sent before"));
    assert_eq!(bodies(&asked)[2..], [r#"{"ref": "T3", "amt": 1.00, "memo": "x"}"#]);
    assert_eq!((states(&j).sent, asked.lock().unwrap().len()), (3, 3));

    // A row that was sent has another amount now.
    now(&j, "T2,10.51,a\"b\nT4,1.00,x\n");
    let e = j.error().await;
    assert!(e.contains("KEY_SENT_WITH_OTHER_CONTENT: 1 rows") && e.contains("id=T2"), "{e}");
    assert_eq!(asked.lock().unwrap().len(), 3);
    // A person wants it sent again; it keeps its number.
    let (_, resolved) = j.build().unwrap();
    engine::settle_sent(&resolved.state_dir, &states(&j).name, engine::SentAs::Key("T2"), false, "").unwrap();
    j.run().await.unwrap();
    assert_eq!(asked.lock().unwrap().len(), 5);
    assert_eq!(number_of(&asked.lock().unwrap()[3]), first);
}

#[tokio::test]
async fn nothing_is_sent_when_a_check_fails() {
    let (base, asked) = serve(|_, _| ok("{}")).await;
    for (rows, node, why) in [
        ("T1,1.00,a\nT1,2.00,b\n", PAY.to_string(), "DUPLICATE_KEYS"),
        ("T1,1.00,a\n,2.00,b\n", PAY.to_string(), "NULL_KEYS"),
        ("T1,1.00,a\n", PAY.replace("${row.amt}", "${row.memo}"), "needs quotation marks"),
        ("T1,1.00,a\n", PAY.replace("keys = [\"id\"]\n", ""), "'keys' must name"),
        ("T1,1.00,a\n", PAY.replace("[\"id\"]", "[\"idd\"]"), "has no column 'idd'"),
        ("T1,1.00,a\n", format!("{PAY}\ndone = true"), "no file is written"),
        ("T1,1.00,a\n", format!("{PAY}\nformat = \"json\""), "format"),
    ] {
        let e = sending(&base, rows, &node).error().await;
        assert!(e.contains(why), "{node}: {e}");
    }
    let mut j = sending(&base, "T1,1.00,a\n", PAY);
    j.body += "~~~~toml test\nid = \"t\"\ntype = \"contract\"\nassert = \"p.COUNT() == c.COUNT() + c.COUNT()\"\n~~~~\n";
    let e = j.error().await;
    assert!(e.contains("RECONCILIATION_CONTRACT_FAILED"), "{e}");
    assert!(asked.lock().unwrap().is_empty() && !j.path().join("w.csv").exists());
}

#[tokio::test]
async fn a_row_that_may_have_arrived_is_left_to_a_person() {
    for lost in ["", "500 Internal Server Error", "504 Gateway Timeout", "503 Service Unavailable", "409 Conflict", "302 Found\r\nLocation: /v1/done"] {
        let (base, asked) = serve(move |p, n| if n == 2 && p == "/v1/pay" { (lost.to_string(), String::new()) } else { ok("{}") }).await;
        let j = sending(&base, "T1,1.00,a\nT2,2.00,b\nT3,3.00,c\n", PAY);
        let e = j.error().await;
        assert!(e.contains("SEND_UNKNOWN") && e.contains("id=T2") && e.contains("1 rows had been sent"), "{lost}: {e}");
        assert!(!j.path().join("w.csv").exists(), "the other outputs wait");
        let there = states(&j);
        assert_eq!((there.sent, keys(&there.unknown).as_str()), (1, "T2"), "{lost}");
        let calls = asked.lock().unwrap().len();
        // The next run sends nothing, not even T3.
        let e = j.error().await;
        assert!(e.contains("SEND_UNKNOWN: it is not known whether 1 rows") && e.contains(&format!("clearpipe sent arrived {} KEY --env dev", there.name)), "{e}");
        assert_eq!(asked.lock().unwrap().len(), calls, "{lost}");

        let (_, resolved) = j.build().unwrap();
        let arrived = lost.is_empty();
        engine::settle_sent(&resolved.state_dir, &there.name, engine::SentAs::Key("T2"), arrived, "").unwrap();
        j.run().await.unwrap();
        let after: Vec<String> = bodies(&asked)[calls..].iter().map(|b| b[9..11].to_string()).collect();
        assert_eq!(after, if arrived { vec!["T3"] } else { vec!["T2", "T3"] }, "{lost}");
        assert!(j.path().join("w.csv").exists());
    }
}

#[tokio::test]
async fn a_row_that_is_refused_is_sent_again_later() {
    let good = Arc::new(Mutex::new(false));
    let now_good = good.clone();
    let (base, asked) = serve(move |_, n| if n == 1 && !*good.lock().unwrap() { ("422 Unprocessable Entity".into(), "no such account".into()) } else { ok("{}") }).await;
    let j = sending(&base, "T1,1.00,a\nT2,2.00,b\n", PAY);
    let e = j.error().await;
    assert!(e.contains("SEND_REFUSED: the service refused 1 of 2 rows: [id=T1: ") && e.contains("no such account"), "{e}");
    assert_eq!(keys(&states(&j).refused), "T1");
    *now_good.lock().unwrap() = true;
    // It may be corrected before it is sent again.
    now(&j, "T1,1.50,a\nT2,2.00,b\n");
    j.run().await.unwrap();
    assert_eq!(asked.lock().unwrap().len(), 3);
    assert_eq!(states(&j).sent, 2);

    // Nothing at all is taken: one try is enough. And too busy to take it: again by itself.
    let (base, asked) = serve(|_, _| ("401 Unauthorized".into(), String::new())).await;
    let e = sending(&base, "T1,1.00,a\nT2,2.00,b\n", PAY).error().await;
    assert!(e.contains("SEND_NOT_ACCEPTED") && asked.lock().unwrap().len() == 1, "{e}");
    let (base, asked) = serve(|_, n| if n < 3 { (format!("{}\r\nRetry-After: 0", if n == 1 { "429 Too Many Requests" } else { "503 Busy" }), String::new()) } else { ok("{}") }).await;
    sending(&base, "T1,1.00,a\n", PAY).run().await.unwrap();
    assert_eq!(asked.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn rows_are_sent_to_a_soap_service() {
    let fault = |code: &str| ("500 Internal Server Error".to_string(), in_soap(ir::SOAP_11, &format!("<s:Fault><faultcode>s:{code}</faultcode><faultstring>no</faultstring></s:Fault>")));
    let node = "uri = \"/Pay.asmx\"\nkeys = [\"id\"]\nsoap = \"urn:pay\"\nbody = \"<Pay xmlns='urn:b'><Ref>${row.id}</Ref><Memo>${row.memo}</Memo></Pay>\"";
    for (reply, why) in [
        (ok(&in_soap(ir::SOAP_11, "<PayResponse/>")), ""),
        (ok(&in_soap(ir::SOAP_11, "")), ""),
        (("202 Accepted".to_string(), String::new()), ""),
        (fault("Client"), "SEND_REFUSED"),
        (fault("Server"), "SEND_UNKNOWN"),
        (ok("<html>Sign in</html>"), "SEND_UNKNOWN"),
    ] {
        let (base, asked) = serve(move |_, _| reply.clone()).await;
        let j = sending(&base, "T1,1.00,a<b\n", node);
        match why {
            "" => drop(j.run().await.unwrap()),
            why => assert!(j.error().await.contains(why), "{why}"),
        }
        let sent = asked.lock().unwrap()[0].clone();
        assert!(sent.contains("soapaction: \"urn:pay\"") && sent.contains("<Ref>T1</Ref><Memo>a&lt;b</Memo></Pay></soap:Body>"), "{sent}");
    }
}

// --- S3 and SFTP --------------------------------------------------------------------------------

/// A folder of its own for each test, `@` in the settings.
fn files(test: &str) -> (Job, impl Fn(&str) -> String) {
    let toml = std::env::var("CLEARPIPE_TEST_FILES").expect("set CLEARPIPE_TEST_FILES to a file with [dev.files]");
    let j = Job::new();
    fs::copy(&toml, j.path().join("connections.toml")).unwrap();
    let folder = format!("cp-{test}-{}", std::process::id());
    (j, move |s: &str| format!("connection = \"files\"\n{}", s.replace('@', &folder)))
}

fn again(j: Job) -> Job {
    Job { body: String::new(), ..j }
}

#[tokio::test]
#[ignore = "needs CLEARPIPE_TEST_FILES"]
async fn files_are_written_and_read_in_every_format() {
    let schema = "id = \"int\"\nname = \"string?\"";
    let (mut j, at) = files("formats");
    j = j.csv("c", schema, "id,name\n1,陳\n2,\n");
    let formats = ["csv", "json", "xml", "parquet", "xlsx"];
    for f in formats {
        j = j.node(&format!("o_{f}"), "sink.file", &at(&format!("input = \"c\"\nuri = \"@/new/資料 1.{f}\"")));
    }
    j = j.node("o_dat", "sink.file", &at("input = \"c\"\nuri = \"@/new/a.dat\"\nformat = \"fixed\"\nencoding = \"big5\"\nblank_if_null = \"all\"\ncolumns = { id = \"int(3)\", name = \"string(4)\" }"));
    let done = j.run().await.unwrap();
    assert!(done.sinks[0].uri.contains("://"), "{:?}", done.sinks);
    j = again(j);
    for f in formats {
        let columns = match f {
            "csv" => format!("[schema]\n{schema}"),
            "xml" => format!("rows = \"rows/row\"\n[columns]\n{schema}"),
            "json" | "xlsx" => format!("[columns]\n{schema}"),
            _ => String::new(),
        };
        j = j.node(f, "source.file", &at(&format!("uri = \"@/new/資料 1.{f}\"\n{columns}"))).out(&format!("w_{f}"), f);
    }
    j = j.node("dat", "source.file", &at("uri = \"@/new/a.dat\"\nformat = \"fixed\"\nencoding = \"big5\"\ncolumns = { id = \"int(3)\", name = \"string(4)?\" }")).out("w_dat", "dat");
    j.run().await.unwrap();
    for f in formats {
        assert_eq!(j.read(&format!("w_{f}")), "id,name\n1,陳\n2,\n", "{f}");
    }
    let fixed = j.read("w_dat");
    assert_eq!(fixed, "id,name,_source_file,_source_row\n1,陳,a.dat,1\n2,,a.dat,2\n", "with the name it has on the server");
}

#[tokio::test]
#[ignore = "needs CLEARPIPE_TEST_FILES"]
async fn folders_and_patterns_are_read_by_name() {
    let (mut j, at) = files("names");
    j = j.csv("c", "id = \"int\"", "id\n1\n").csv("d", "id = \"int\"", "id\n2\n").csv("none", "id = \"int\"", "id\n");
    for (id, from, name) in [("a", "d", "in/t_2.csv"), ("b", "c", "in/t_1.csv"), ("e", "none", "in/t_0.csv"), ("x", "c", "in/x.txt"), ("h", "c", "in/_h.csv"), ("s", "c", "in/below/t_3.csv")] {
        let format = "format = \"csv\"";
        j = j.node(&format!("o{id}"), "sink.file", &at(&format!("input = \"{from}\"\nuri = \"@/{name}\"\n{format}")));
    }
    j.run().await.unwrap();
    j = again(j);
    for (uri, rows) in [("@/in/t_*.csv", "id\n1\n2\n"), ("@/in", "id\n1\n2\n"), ("@/in/", "id\n1\n2\n"), ("@/in/t_1.csv", "id\n1\n")] {
        j = again(j).node("s", "source.file", &at(&format!("uri = \"{uri}\"\nformat = \"csv\"\n[schema]\nid = \"int\""))).out("w", "s");
        j.run().await.unwrap_or_else(|e| panic!("{uri}: {e:#}"));
        assert_eq!(j.read("w"), rows, "{uri}");
    }
    for (settings, why) in [
        ("uri = \"@/in/none.csv\"", "does not exist"),
        ("uri = \"@/in/z*.csv\"", "no files match"),
        ("uri = \"@/*/t_1.csv\"", "only possible in the name"),
        ("uri = \"@/in/t_1.csv\"\npreflight = { require_done_file = true }", "missing trigger marker"),
        ("uri = \"@/in/t_1.csv\"\nquery = { a = 1 }", "only for connections of type \"http\""),
    ] {
        j = again(j).node("s", "source.file", &at(settings)).out("w", "s");
        let e = j.error().await;
        assert!(e.contains(why), "{settings}: {e}");
    }
}

#[tokio::test]
#[ignore = "needs CLEARPIPE_TEST_FILES"]
async fn a_large_file_arrives_whole_and_a_failed_run_changes_nothing() {
    let (mut j, at) = files("large");
    let rows: String = (0..1_500_000).map(|i| format!("{i},{:016x}\n", (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15))).collect();
    let data = format!("id,name\n{rows}");
    assert!(data.len() > 30 << 20);
    let schema = "id = \"int\"\nname = \"string\"";
    j = j.csv("c", schema, &data).node("o", "sink.file", &at("input = \"c\"\nuri = \"@/big.csv\""));
    j.run().await.unwrap();
    let read = |j: Job| again(j).node("s", "source.file", &at(&format!("uri = \"@/big.csv\"\n[schema]\n{schema}"))).out("w", "s");
    j = read(j);
    j.run().await.unwrap();
    assert!(j.read("w") == data);
    // Another file of the same run cannot be written, so this one must stay as it is.
    let nowhere = at("input = \"c\"\nuri = \"@/big.csv/x/y.csv\"");
    let bad = again(j).csv("c", schema, "id,name\n1,x\n").node("o", "sink.file", &at("input = \"c\"\nuri = \"@/big.csv\""));
    let s3 = fs::read_to_string(bad.path().join("connections.toml")).unwrap().contains("\"s3\"");
    j = if s3 {
        // S3 takes any name, so a full disk of our own has to do: the local target is a folder that is not empty.
        let taken = bad.path().join("f").join("x");
        fs::create_dir_all(taken.parent().unwrap()).unwrap();
        fs::write(&taken, "").unwrap();
        bad.node("p", "sink.file", &format!("input = \"c\"\nformat = \"csv\"\nuri = \"{}/y.csv\"", taken.display().to_string().replace('\\', "/")))
    } else {
        bad.node("p", "sink.file", &nowhere)
    };
    j.error().await;
    j = read(j);
    j.run().await.unwrap();
    assert!(j.read("w") == data, "the failed run must not replace the file");
    // Replacing works, and leaves nothing else behind.
    j = again(j).csv("c", schema, "id,name\n1,x\n").node("o", "sink.file", &at("input = \"c\"\nuri = \"@/big.csv\""));
    j.run().await.unwrap();
    j = read(j);
    j.run().await.unwrap();
    assert_eq!(j.read("w"), "id,name\n1,x\n");
}

#[tokio::test]
#[ignore = "needs CLEARPIPE_TEST_FILES"]
async fn a_done_file_follows_its_file() {
    let (mut j, at) = files("done");
    let sink = at("input = \"c\"\nuri = \"@/out/t.csv\"\ndone = true\nheader = \"H\"\ntrailer = \"T{count}\"");
    let read = at("uri = \"@/out/t.csv\"\npreflight = { require_done_file = true }\n[schema]\nH = \"string\"");
    // The second time the old mark is replaced too.
    for rows in ["id\n1\n", "id\n1\n2\n"] {
        j = again(j).csv("c", "id = \"int\"", rows).node("o", "sink.file", &sink);
        j.run().await.unwrap();
        j = again(j).node("s", "source.file", &read).out("w", "s");
        j.run().await.unwrap();
        assert_eq!(j.read("w"), format!("H\n{rows}T{}\n", rows.lines().count() - 1));
    }
}

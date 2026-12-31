//! XML that systems send to each other, plain or in a SOAP envelope. Used by both sides: the
//! services that are called, and `source.file` when it calls somebody else.

use encoding_rs::{Encoding, UTF_8};
use ir::tree::is_xml_name;
use ir::{SOAP_11, SOAP_12};
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::{Namespace, ResolveResult};
use quick_xml::NsReader;
use serde_json::Value;

use crate::tree::xml_to_json;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    V11,
    V12,
}

impl Version {
    pub fn namespace(self) -> &'static str {
        match self {
            Self::V11 => SOAP_11,
            Self::V12 => SOAP_12,
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            Self::V11 => "text/xml;charset=utf-8",
            Self::V12 => "application/soap+xml;charset=utf-8",
        }
    }
}

/// The outermost element of what was sent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Outermost {
    pub name: String,
    pub namespace: String,
    /// The elements in it are in the namespace too.
    pub qualified: bool,
}

/// An XML document, taken out of its envelope.
#[derive(Debug, PartialEq, Eq)]
pub struct Document<'t> {
    pub soap: Option<Version>,
    /// Without the envelope. `None`: the envelope is empty.
    pub content: Option<(&'t str, Outermost)>,
    /// A part of the header that the sender insists on. Nothing in a header is understood here.
    pub must_understand: Option<String>,
}

/// The text, whatever its encoding: a byte order mark comes first, then what the HTTP header says,
/// then what the document says.
pub fn decode(bytes: &[u8], content_type: Option<&str>) -> Result<String, String> {
    let named = |n: &str| {
        Encoding::for_label(n.trim_matches(['"', '\'', ' ']).as_bytes()).ok_or_else(|| format!("the encoding '{n}' is not known"))
    };
    let charset = content_type.and_then(|c| {
        c.split(';').skip(1).find_map(|p| p.split_once('=').filter(|(k, _)| k.trim().eq_ignore_ascii_case("charset")).map(|(_, v)| v))
    });
    let (encoding, skip) = match (Encoding::for_bom(bytes), charset) {
        (Some((e, n)), _) => (e, n),
        (None, Some(c)) => (named(c)?, 0),
        (None, None) => (declared(bytes).map_or(Ok(UTF_8), |n| named(&n))?, 0),
    };
    encoding
        .decode_without_bom_handling_and_without_replacement(&bytes[skip..])
        .map(|t| t.into_owned())
        .ok_or_else(|| format!("the text is not {}", encoding.name()))
}

fn declared(bytes: &[u8]) -> Option<String> {
    let start = String::from_utf8_lossy(&bytes[..bytes.len().min(512)]);
    let declaration = start.trim_start().strip_prefix("<?xml")?.split("?>").next()?;
    declaration.split_once("encoding")?.1.split(['"', '\'']).nth(1).map(String::from)
}

/// Whether this is XML and not JSON.
pub fn looks_like_xml(bytes: &[u8]) -> bool {
    match Encoding::for_bom(bytes) {
        Some((e, _)) if e != UTF_8 => true,
        Some((_, n)) => looks_like_xml(&bytes[n..]),
        None => bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'<'),
    }
}

/// Find the outermost element, in the envelope if there is one. A document type is refused, so
/// that nobody can define entities; nothing outside the text is ever read.
pub fn open(text: &str) -> Result<Document<'_>, String> {
    let text = text.trim_start_matches('\u{feff}');
    let bad = |e: &dyn std::fmt::Display| format!("XML_PARSE_ERROR: {e}");
    let mut reader = NsReader::from_str(text);
    let mut soap = None;
    let mut must_understand = None;
    // The elements that are open, and whether each belongs to SOAP.
    let mut open: Vec<(String, bool)> = Vec::new();
    // Where the content begins, how deep it is, and where it ends.
    let mut content: Option<(usize, usize, Outermost)> = None;
    let mut end = None;
    loop {
        let before = reader.buffer_position() as usize;
        let event = reader.read_event().map_err(|e| bad(&e))?;
        let (e, empty) = match &event {
            Event::Start(e) => (e, false),
            Event::Empty(e) => (e, true),
            Event::End(_) => {
                open.pop();
                if content.as_ref().is_some_and(|(_, depth, _)| *depth == open.len()) && end.is_none() {
                    end = Some(reader.buffer_position() as usize);
                }
                continue;
            }
            Event::DocType(_) => return Err("XML_PARSE_ERROR: a document type (DOCTYPE) is not allowed".to_string()),
            Event::Eof if open.is_empty() => break,
            Event::Eof => return Err("XML_PARSE_ERROR: the text ends too early".to_string()),
            _ => continue,
        };
        let (name, namespace) = named(&reader, e);
        let depth = open.len();
        let of_soap = soap.is_some_and(|v: Version| v.namespace() == namespace);
        let inside = |n: &str| depth == 2 && open[1].1 && open[1].0 == n;
        if depth == 0 && (soap.is_some() || content.is_some()) {
            return Err("XML_PARSE_ERROR: there is more than one outermost element".to_string());
        }
        if depth == 0 && name == "Envelope" {
            soap = [Version::V11, Version::V12].into_iter().find(|v| v.namespace() == namespace);
            if soap.is_none() && namespace.contains("soap") {
                return Err(format!("NOT_SOAP: '{namespace}' is neither SOAP 1.1 nor SOAP 1.2"));
            }
        }
        match (&mut content, soap) {
            (None, None) => content = Some((before, 0, Outermost { name: name.clone(), namespace, qualified: false })),
            (None, Some(_)) if inside("Body") => {
                content = Some((before, 2, Outermost { name: name.clone(), namespace, qualified: false }));
            }
            (Some(_), Some(_)) if inside("Body") => {
                return Err("NOT_SOAP: the Body holds more than one element".to_string());
            }
            (Some((_, at, outer)), _) if depth == *at + 1 && end.is_none() => {
                outer.qualified |= !namespace.is_empty() && namespace == outer.namespace;
            }
            (_, Some(_)) if inside("Header") && insists(&reader, e) => {
                must_understand.get_or_insert(name.clone());
            }
            _ => {}
        }
        if empty {
            if content.as_ref().is_some_and(|(_, at, _)| *at == depth) && end.is_none() {
                end = Some(reader.buffer_position() as usize);
            }
        } else {
            open.push((name, of_soap));
        }
    }
    let content = match (content, end) {
        (Some((_, 0, outer)), Some(_)) => Some((text, outer)),
        (Some((from, _, outer)), Some(to)) => Some((&text[from..to], outer)),
        _ if soap.is_some() => None,
        _ => return Err("XML_PARSE_ERROR: there is no element".to_string()),
    };
    Ok(Document { soap, content, must_understand })
}

fn named(reader: &NsReader<&[u8]>, e: &BytesStart) -> (String, String) {
    let (space, name) = reader.resolver().resolve_element(e.name());
    let space = match space {
        ResolveResult::Bound(Namespace(n)) => n.to_string(),
        _ => String::new(),
    };
    (name.into_inner().to_string(), space)
}

fn insists(reader: &NsReader<&[u8]>, e: &BytesStart) -> bool {
    e.attributes().flatten().any(|a| {
        let (space, name) = reader.resolver().resolve_attribute(a.key);
        let of_soap = matches!(space, ResolveResult::Bound(Namespace(n)) if n == SOAP_11 || n == SOAP_12);
        of_soap && name.into_inner() == "mustUnderstand" && matches!(&*a.value, "1" | "true")
    })
}

/// What a fault says, if `content` is one: its code and its text.
pub fn fault(content: &str) -> Result<Option<String>, String> {
    let all = xml_to_json(content)?;
    let Some(f) = all.get("Fault") else { return Ok(None) };
    let text = |v: Option<&Value>| match v {
        Some(Value::String(s)) => Some(s.trim().to_string()),
        // With an attribute such as xml:lang.
        Some(Value::Object(o)) => o.get("").and_then(Value::as_str).map(|s| s.trim().to_string()),
        _ => None,
    };
    let first = |v: Option<&Value>| match v {
        Some(Value::Array(l)) => l.first().cloned(),
        v => v.cloned(),
    };
    let code = text(f.get("faultcode")).or_else(|| text(f.pointer("/Code/Value")));
    let reason = text(f.get("faultstring")).or_else(|| text(first(f.pointer("/Reason/Text")).as_ref()));
    let mut said = [code, reason].into_iter().flatten().collect::<Vec<_>>().join(": ");
    if said.is_empty() {
        said = "the fault says nothing about its cause".to_string();
    }
    Ok(Some(said))
}

/// Put `content` into an envelope. It must not begin with an XML declaration.
pub fn wrap(version: Version, content: &str) -> String {
    let space = version.namespace();
    format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<soap:Envelope xmlns:soap=\"{space}\"><soap:Body>{content}</soap:Body></soap:Envelope>")
}

/// XML without its declaration.
pub fn without_declaration(text: &str) -> &str {
    let text = text.trim_start_matches('\u{feff}').trim();
    match text.strip_prefix("<?xml").filter(|t| t.starts_with(char::is_whitespace)).and_then(|t| t.split_once("?>")) {
        Some((_, rest)) => rest.trim_start(),
        None => text,
    }
}

/// The opposite of [`xml_to_json`]: a list repeats the element, null leaves it out.
pub fn write(out: &mut String, name: &str, value: &Value) -> Result<(), String> {
    write_with(out, name, "", value)
}

/// The outermost element with its namespace, written the way the other side writes its own.
pub fn write_outermost(out: &mut String, outer: &Outermost, value: &Value) -> Result<(), String> {
    let space = escape(&outer.namespace)?;
    match (space.is_empty(), outer.qualified) {
        (true, _) => write_with(out, &outer.name, "", value),
        (_, true) => write_with(out, &outer.name, &format!(" xmlns=\"{space}\""), value),
        _ => {
            element_name(&outer.name)?;
            write_with(out, &format!("m:{}", outer.name), &format!(" xmlns:m=\"{space}\""), value)
        }
    }
}

fn write_with(out: &mut String, name: &str, more: &str, value: &Value) -> Result<(), String> {
    if more.is_empty() {
        element_name(name)?;
    }
    let text = match value {
        Value::Null if more.is_empty() => return Ok(()),
        Value::Array(all) => return all.iter().try_for_each(|v| write_with(out, name, more, v)),
        Value::Object(o) => {
            out.push_str(&format!("<{name}{more}"));
            for (k, v) in o {
                if let Some(attribute) = k.strip_prefix('@').filter(|_| !v.is_null()) {
                    element_name(attribute)?;
                    out.push_str(&format!(" {attribute}=\"{}\"", escape(&plain(v))?));
                }
            }
            out.push('>');
            for (k, v) in o.iter().filter(|(k, _)| !k.starts_with('@')) {
                if k.is_empty() { out.push_str(&escape(&plain(v))?) } else { write(out, k, v)? }
            }
            out.push_str(&format!("</{name}>"));
            return Ok(());
        }
        v => plain(v),
    };
    out.push_str(&format!("<{name}{more}>{}</{name}>", escape(&text)?));
    Ok(())
}

fn element_name(name: &str) -> Result<(), String> {
    match is_xml_name(name) {
        true => Ok(()),
        false => Err(format!("'{name}' cannot be the name of an XML element; rename the column first")),
    }
}

fn plain(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        v => v.to_string(),
    }
}

/// For the text of an element and for an attribute.
pub fn escape(text: &str) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            // Readers turn a bare carriage return into a line feed.
            '\r' => out.push_str("&#13;"),
            '\t' | '\n' => out.push(c),
            c if c < ' ' || c == '\u{fffe}' || c == '\u{ffff}' => {
                return Err("a value has a control character, which XML cannot hold".to_string());
            }
            c => out.push(c),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(space: &str, header: &str, body: &str) -> String {
        format!("<?xml version='1.0'?><!-- a --><s:Envelope xmlns:s=\"{space}\"><s:Header>{header}</s:Header>\n<s:Body> {body} </s:Body></s:Envelope>\n")
    }

    #[test]
    fn an_envelope_is_taken_off() {
        for (space, v) in [(SOAP_11, Version::V11), (SOAP_12, Version::V12)] {
            let text = envelope(space, "", "<b:Get xmlns:b=\"urn:b\"><b:id>1</b:id><Body/></b:Get>");
            let d = open(&text).unwrap();
            let (inner, outer) = d.content.unwrap();
            assert_eq!((d.soap, d.must_understand), (Some(v), None));
            assert_eq!(inner, "<b:Get xmlns:b=\"urn:b\"><b:id>1</b:id><Body/></b:Get>");
            assert_eq!(outer, Outermost { name: "Get".into(), namespace: "urn:b".into(), qualified: true });
        }
        assert_eq!(open(&envelope(SOAP_11, "", "")).unwrap().content, None);
        assert_eq!(open(&envelope(SOAP_11, "", "<a/>")).unwrap().content.unwrap().0, "<a/>");
        let d = open(&envelope(SOAP_11, "<w:Security xmlns:w='urn:w' s:mustUnderstand='1'><x/></w:Security>", "<a/>")).unwrap().must_understand;
        assert_eq!(d.as_deref(), Some("Security"));
        assert!(open(&envelope(SOAP_11, "", "<a/><b/>")).unwrap_err().contains("more than one element"));
        assert!(open("<Envelope xmlns=\"http://old.example/soap\"/>").unwrap_err().contains("neither SOAP 1.1 nor"));
        // Another document of that name, and one whose children have no namespace.
        assert_eq!(open("<Envelope><a/></Envelope>").unwrap().soap, None);
        let outer = open("<m:a xmlns:m='urn:a'><b><m:c/></b></m:a>").unwrap().content.unwrap().1;
        assert_eq!(outer, Outermost { name: "a".into(), namespace: "urn:a".into(), qualified: false });
    }

    #[test]
    fn nothing_can_be_defined_or_fetched() {
        for bad in [
            "<!DOCTYPE a [<!ENTITY x SYSTEM \"file:///etc/passwd\">]><a>&x;</a>",
            "<!DOCTYPE a [<!ENTITY x \"1\"><!ENTITY y \"&x;&x;\">]><a>&y;</a>",
        ] {
            assert!(open(bad).unwrap_err().contains("DOCTYPE"), "{bad}");
        }
        assert!(xml_to_json("<a>&x;</a>").is_err() && xml_to_json("<a b=\"&x;\"/>").is_err());
        assert!(xml_to_json(&("<a>".repeat(300) + &"</a>".repeat(300))).unwrap_err().contains("inside each other"));
        let many: String = (0..2000).map(|n| format!(" a{n}=''")).collect();
        assert!(xml_to_json(&format!("<a{many}/>")).unwrap_err().contains("attributes"));
        assert!(open("<a><b></a>").is_err() && open("").is_err() && open("text").is_err());
    }

    #[test]
    fn values_go_to_xml_and_back() {
        let text = "<r><t no=\"1\"><amt ccy=\"HKD\">1.50</amt><n>陳 &amp; &lt;a&gt;</n></t><t/><t><n/></t></r>";
        let v = xml_to_json(text).unwrap();
        assert_eq!(v.to_string(), r#"{"r":{"t":[{"@no":"1","amt":{"":"1.50","@ccy":"HKD"},"n":"陳 & <a>"},null,{"n":null}]}}"#);
        let mut out = String::new();
        write(&mut out, "r", &v["r"]).unwrap();
        assert_eq!(out, "<r><t no=\"1\"><amt ccy=\"HKD\">1.50</amt><n>陳 &amp; &lt;a&gt;</n></t><t></t></r>");
        assert!(write(&mut out, "a b", &v).is_err() && write(&mut out, "a", &"\u{1}".into()).is_err());
        let mut both = [String::new(), String::new()];
        for (qualified, out) in [true, false].into_iter().zip(&mut both) {
            write_outermost(out, &Outermost { name: "A".into(), namespace: "urn:x".into(), qualified }, &v["r"]["t"][2]).unwrap();
        }
        assert_eq!(both, ["<A xmlns=\"urn:x\"></A>", "<m:A xmlns:m=\"urn:x\"></m:A>"]);
    }

    #[test]
    fn the_encoding_is_found() {
        let (big5, ..) = encoding_rs::BIG5.encode("<?xml version=\"1.0\" encoding=\"Big5\"?><a>陳</a>");
        assert!(decode(&big5, None).unwrap().contains("陳"));
        assert!(decode(&big5, Some("text/xml; charset=\"big5\"")).unwrap().contains("陳"));
        assert!(decode(&big5, Some("text/xml;charset=utf-8")).is_err());
        let wide: Vec<u8> = "\u{feff}<a>陳</a>".encode_utf16().flat_map(u16::to_le_bytes).collect();
        assert!(looks_like_xml(&wide));
        assert_eq!(decode(&wide, None).unwrap(), "<a>陳</a>");
        assert!(looks_like_xml(b"\xef\xbb\xbf <a/>") && !looks_like_xml(b" {\"a\":\"<\"}") && !looks_like_xml(b""));
    }

    #[test]
    fn a_fault_is_read() {
        let old = "<s:Fault xmlns:s='x'><faultcode>s:Client</faultcode><faultstring xml:lang='en'>no such day</faultstring></s:Fault>";
        assert_eq!(fault(old).unwrap().unwrap(), "s:Client: no such day");
        let new = "<s:Fault xmlns:s='x'><s:Code><s:Value>s:Sender</s:Value></s:Code><s:Reason><s:Text xml:lang='en'>no</s:Text><s:Text xml:lang='fr'>non</s:Text></s:Reason></s:Fault>";
        assert_eq!(fault(new).unwrap().unwrap(), "s:Sender: no");
        assert_eq!(fault("<a/>").unwrap(), None);
    }
}

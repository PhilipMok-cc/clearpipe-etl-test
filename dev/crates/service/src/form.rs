//! What a call is written in: JSON, XML or SOAP. It is seen from the body, and the answer comes back
//! in the same form.

use chrono_tz::Tz;
use connectors::soap::{self, looks_like_xml, Outermost, Version};
use datafusion::arrow::array::RecordBatch;
use hyper::header::CONTENT_TYPE;
use hyper::HeaderMap;
use serde_json::{json, Value};

use crate::json::{inputs_of, read_body, xml_inputs, Refused};
use crate::live::Answer;
use crate::mapping::{leftover, Leftover, Placed};

#[derive(Debug, Clone, Default, PartialEq)]
pub enum Form {
    #[default]
    Json,
    /// With the outermost element of the call.
    Xml(Outermost),
    Soap(Version, Outermost),
}

/// A body that has been taken apart.
#[derive(Debug)]
pub struct Body {
    value: Value,
    xml: bool,
}

/// An answer as it goes out.
#[derive(Debug, PartialEq)]
pub struct Written {
    pub status: u16,
    pub content_type: &'static str,
    pub body: Vec<u8>,
}

impl Form {
    /// From the headers alone, for answers that are given before the body is read.
    pub fn guess(headers: &HeaderMap) -> Self {
        let kind = headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or_default().to_ascii_lowercase();
        let kind = kind.split(';').next().unwrap_or_default().trim();
        match kind {
            "application/soap+xml" => Self::Soap(Version::V12, Outermost::default()),
            "text/xml" | "application/xml" if headers.contains_key("soapaction") => Self::Soap(Version::V11, Outermost::default()),
            "text/xml" | "application/xml" => Self::Xml(Outermost::default()),
            _ => Self::Json,
        }
    }

    /// The form is also known when the body cannot be used, so that the caller can read why.
    pub fn read(bytes: &[u8], content_type: Option<&str>) -> (Self, Result<Body, Refused>) {
        if !looks_like_xml(bytes) {
            return (Self::Json, read_body(bytes).map(Body::json));
        }
        let bad = |message: String| Refused { code: "invalid_xml", message };
        let text = match soap::decode(bytes, content_type) {
            Ok(t) => t,
            Err(m) => return (Self::Xml(Outermost::default()), Err(bad(m))),
        };
        let document = match soap::open(&text) {
            Ok(d) => d,
            Err(m) => {
                let form = match [Version::V11, Version::V12].into_iter().find(|v| text.contains(v.namespace())) {
                    Some(v) => Self::Soap(v, Outermost::default()),
                    None if m.starts_with("NOT_SOAP") => Self::Soap(Version::V11, Outermost::default()),
                    None => Self::Xml(Outermost::default()),
                };
                return (form, Err(bad(m)));
            }
        };
        let outer = document.content.as_ref().map(|(_, o)| o.clone()).unwrap_or_default();
        let form = match document.soap {
            Some(v) => Self::Soap(v, outer),
            None => Self::Xml(outer),
        };
        let value = match (document.must_understand, document.content) {
            (Some(name), _) => Err(Refused { code: "not_understood", message: format!("the header '{name}' has mustUnderstand, and this service does not use it") }),
            (None, None) => Err(Refused { code: "invalid_body", message: "the envelope is empty".to_string() }),
            (None, Some((content, _))) => connectors::tree::xml_to_json(content).map_err(bad),
        };
        (form, value.map(|value| Body { value, xml: true }))
    }

    /// Write an answer, whose body is JSON, in this form.
    pub fn write(&self, a: &Answer) -> Written {
        let as_json = |status, body: &[u8]| Written { status, content_type: "application/json", body: body.to_vec() };
        if *self == Self::Json {
            return as_json(a.status, &a.body);
        }
        match self.xml(a) {
            Ok(w) => w,
            Err(m) => {
                engine::log!("an answer cannot be written as XML: {m}");
                let failed = Answer::error(500, "failed", "the answer cannot be written as XML; its operators can find this call by its X-Request-Id");
                self.xml(&failed).unwrap_or_else(|_| as_json(500, &failed.body))
            }
        }
    }

    fn xml(&self, a: &Answer) -> Result<Written, String> {
        let value: Value = serde_json::from_slice(&a.body).map_err(|e| e.to_string())?;
        let (soap, outer) = match self {
            Self::Json => (None, &Outermost::default()),
            Self::Xml(o) => (None, o),
            Self::Soap(v, o) => (Some(*v), o),
        };
        let mut out = String::new();
        let failed = value.get("error").filter(|_| a.status >= 400);
        match (failed, soap) {
            (None, _) => {
                let answer = Outermost { name: answer_name(&outer.name), ..outer.clone() };
                soap::write_outermost(&mut out, &answer, &value)?;
            }
            (Some(e), None) => soap::write(&mut out, "error", e)?,
            (Some(e), Some(v)) => write_fault(&mut out, v, a, e)?,
        }
        let body = match soap {
            Some(v) => soap::wrap(v, &out),
            None => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n{out}"),
        };
        Ok(Written {
            status: soap.map_or(a.status, |v| fault_status(v, a.status)),
            content_type: soap.map_or("application/xml;charset=utf-8", Version::content_type),
            body: body.into_bytes(),
        })
    }
}

/// `Score` and `ScoreRequest` are answered with `ScoreResponse`.
fn answer_name(name: &str) -> String {
    match (name, name.strip_suffix("Request"), name.strip_suffix("request")) {
        ("", ..) => "response".to_string(),
        (_, _, Some(n)) => format!("{n}response"),
        (_, Some(n), _) => format!("{n}Response"),
        _ => format!("{name}Response"),
    }
}

/// Programs that speak SOAP only read a fault with these. What a caller has to do before it looks at
/// the answer, such as sending a key or waiting, keeps its own.
fn fault_status(v: Version, status: u16) -> u16 {
    match (v, status) {
        (Version::V11, 400 | 408 | 422 | 504) => 500,
        (Version::V12, 408 | 422) => 400,
        (Version::V12, 504) => 500,
        _ => status,
    }
}

fn write_fault(out: &mut String, v: Version, a: &Answer, error: &Value) -> Result<(), String> {
    let text = error.get("message").and_then(Value::as_str).unwrap_or_default();
    let text = soap::escape(text).unwrap_or_else(|_| text.chars().filter(|c| !c.is_control()).collect::<String>().replace(['<', '&'], " "));
    // Is it the call, or this side?
    let theirs = a.status < 500 && a.status != 429;
    let mut detail = String::new();
    soap::write(&mut detail, "error", &json!({ "code": a.code }))?;
    let code = match (a.code.as_str(), v, theirs) {
        ("not_understood", ..) => "MustUnderstand",
        (_, Version::V11, true) => "Client",
        (_, Version::V11, false) => "Server",
        (_, Version::V12, true) => "Sender",
        (_, Version::V12, false) => "Receiver",
    };
    out.push_str(&match v {
        Version::V11 => format!("<soap:Fault><faultcode>soap:{code}</faultcode><faultstring>{text}</faultstring><detail>{detail}</detail></soap:Fault>"),
        Version::V12 => format!(
            "<soap:Fault><soap:Code><soap:Value>soap:{code}</soap:Value></soap:Code><soap:Reason><soap:Text xml:lang=\"en\">{text}</soap:Text></soap:Reason><soap:Detail>{detail}</soap:Detail></soap:Fault>"
        ),
    });
    Ok(())
}

impl Body {
    pub fn json(value: Value) -> Self {
        Self { value, xml: false }
    }

    /// Where the inputs are in this body.
    fn placed(&self, inputs: &[Placed]) -> Vec<Placed> {
        let root = self.value.as_object().and_then(|o| o.keys().next()).map(String::as_str).unwrap_or_default();
        inputs.iter().map(|i| i.within(root)).collect()
    }

    /// The rows of every input. Times in XML that have an offset are turned into `zone`.
    pub fn inputs(&self, inputs: &[Placed], zone: Tz) -> Result<Vec<(String, RecordBatch)>, Refused> {
        match self.xml {
            true => xml_inputs(&self.value, &self.placed(inputs), zone),
            false => inputs_of(&self.value, inputs),
        }
    }

    pub fn leftover(&self, inputs: &[Placed]) -> Leftover {
        match self.xml {
            true => leftover(&self.value, &self.placed(inputs)),
            false => leftover(&self.value, inputs),
        }
    }
}

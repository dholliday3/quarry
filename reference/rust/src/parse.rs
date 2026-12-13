//! Text extraction: turns a file's bytes into plain text.
//!
//! Extractors are a plug-in point: each says which extensions it handles.
//! The defaults are pure Rust, so the binary stays self-contained: PDF
//! (`pdf-extract`), Word, PowerPoint and OpenDocument text (their XML read
//! straight out of the zip), spreadsheets (`calamine`), HTML, and plain text.

use anyhow::{Context, Result, anyhow, bail};
use std::io::{Cursor, Read};

/// Files larger than this are skipped rather than parsed.
pub const MAX_FILE_BYTES: usize = 25 * 1024 * 1024;
/// Extracted text beyond this is cut, so one huge export can't flood the index.
pub const MAX_TEXT_BYTES: usize = 4 * 1024 * 1024;

pub trait Extractor: Send + Sync {
    /// Lowercase file extensions this extractor reads, without the dot.
    fn extensions(&self) -> &'static [&'static str];
    fn extract(&self, bytes: &[u8]) -> Result<String>;
}

pub struct PlainText;
pub struct Html;
pub struct Pdf;
pub struct OfficeXml;
pub struct Spreadsheet;

impl Extractor for PlainText {
    fn extensions(&self) -> &'static [&'static str] {
        &[
            "md", "markdown", "mdx", "txt", "text", "rst", "csv", "tsv", "json", "yaml", "yml",
            "log",
        ]
    }
    fn extract(&self, bytes: &[u8]) -> Result<String> {
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }
}

impl Extractor for Html {
    fn extensions(&self) -> &'static [&'static str] {
        &["html", "htm"]
    }
    fn extract(&self, bytes: &[u8]) -> Result<String> {
        Ok(html_to_text(&String::from_utf8_lossy(bytes)))
    }
}

impl Extractor for Pdf {
    fn extensions(&self) -> &'static [&'static str] {
        &["pdf"]
    }
    fn extract(&self, bytes: &[u8]) -> Result<String> {
        // pdf-extract can panic on malformed files; contain it.
        let owned = bytes.to_vec();
        let result = std::panic::catch_unwind(move || pdf_extract::extract_text_from_mem(&owned));
        match result {
            Ok(Ok(text)) => Ok(text),
            Ok(Err(e)) => Err(anyhow!("pdf: {e}")),
            Err(_) => Err(anyhow!("pdf: the parser could not read this file")),
        }
    }
}

impl Extractor for OfficeXml {
    fn extensions(&self) -> &'static [&'static str] {
        &["docx", "pptx", "odt", "odp"]
    }
    fn extract(&self, bytes: &[u8]) -> Result<String> {
        let mut zip =
            zip::ZipArchive::new(Cursor::new(bytes)).context("not a valid Office file")?;
        let names: Vec<String> = zip
            .file_names()
            .filter_map(|n| n.ok().map(|n| n.into_owned()))
            .collect();
        let mut parts: Vec<String> = Vec::new();
        if names.iter().any(|n| n == "word/document.xml") {
            parts.push("word/document.xml".into());
        } else if names.iter().any(|n| n.starts_with("ppt/slides/slide")) {
            let mut slides: Vec<&String> = names
                .iter()
                .filter(|n| n.starts_with("ppt/slides/slide") && n.ends_with(".xml"))
                .collect();
            slides.sort_by_key(|n| {
                n.trim_start_matches("ppt/slides/slide")
                    .trim_end_matches(".xml")
                    .parse::<u32>()
                    .unwrap_or(0)
            });
            parts.extend(slides.into_iter().cloned());
        } else if names.iter().any(|n| n == "content.xml") {
            parts.push("content.xml".into());
        } else {
            bail!("unrecognised Office file");
        }
        let mut out = String::new();
        for name in parts {
            let mut xml = String::new();
            zip.by_name(&name)?.read_to_string(&mut xml)?;
            out.push_str(&office_xml_to_text(&xml));
            out.push('\n');
        }
        Ok(out)
    }
}

impl Extractor for Spreadsheet {
    fn extensions(&self) -> &'static [&'static str] {
        &["xlsx", "xlsm", "xls", "ods"]
    }
    fn extract(&self, bytes: &[u8]) -> Result<String> {
        use calamine::Reader;
        let mut book = calamine::open_workbook_auto_from_rs(Cursor::new(bytes.to_vec()))
            .context("not a readable spreadsheet")?;
        let mut out = String::new();
        for name in book.sheet_names() {
            let range = book.worksheet_range(&name)?;
            out.push_str(&format!("Sheet: {name}\n"));
            for row in range.rows() {
                let cells: Vec<String> = row.iter().map(|c| c.to_string()).collect();
                if cells.iter().any(|c| !c.is_empty()) {
                    out.push_str(&cells.join(" | "));
                    out.push('\n');
                }
            }
        }
        Ok(out)
    }
}

/// The default extractors, in the order they are tried.
pub fn defaults() -> Vec<Box<dyn Extractor>> {
    vec![
        Box::new(PlainText),
        Box::new(Html),
        Box::new(Pdf),
        Box::new(OfficeXml),
        Box::new(Spreadsheet),
    ]
}

pub fn extension(name: &str) -> String {
    name.rsplit_once('.')
        .map(|(_, e)| e.to_lowercase())
        .unwrap_or_default()
}

pub fn supported(name: &str) -> bool {
    let ext = extension(name);
    defaults()
        .iter()
        .any(|e| e.extensions().contains(&ext.as_str()))
}

/// Extract text from a file by its name's extension. `Ok(None)` when no
/// extractor handles it.
pub fn extract(name: &str, bytes: &[u8]) -> Result<Option<String>> {
    if bytes.len() > MAX_FILE_BYTES {
        bail!("{name} is larger than {} MB", MAX_FILE_BYTES / 1024 / 1024);
    }
    let ext = extension(name);
    for e in defaults() {
        if e.extensions().contains(&ext.as_str()) {
            let text = e
                .extract(bytes)
                .with_context(|| format!("extract text from {name}"))?;
            let text = normalize(&text);
            return Ok(Some(
                crate::util::truncate_bytes(&text, MAX_TEXT_BYTES).to_string(),
            ));
        }
    }
    Ok(None)
}

/// Drop blank lines and trailing spaces left by extraction.
fn normalize(text: &str) -> String {
    text.lines()
        .map(str::trim_end)
        .filter(|l| !l.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn unescape_xml(s: &str) -> String {
    if !s.contains('&') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let tail = &rest[i..];
        let Some(end) = tail.find(';').filter(|&e| e <= 10) else {
            out.push('&');
            rest = &tail[1..];
            continue;
        };
        let entity = &tail[1..end];
        let ch = match entity {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            "nbsp" => Some(' '),
            e if e.starts_with("#x") => u32::from_str_radix(&e[2..], 16)
                .ok()
                .and_then(char::from_u32),
            e if e.starts_with('#') => e[1..].parse().ok().and_then(char::from_u32),
            _ => None,
        };
        match ch {
            Some(c) => {
                out.push(c);
                rest = &tail[end + 1..];
            }
            None => {
                out.push('&');
                rest = &tail[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// Text runs of Word (`w:t`), PowerPoint (`a:t`) and OpenDocument
/// (`text:p`, `text:h`) XML, with a line break per paragraph.
fn office_xml_to_text(xml: &str) -> String {
    let mut out = String::new();
    let mut rest = xml;
    let mut in_text = false;
    while let Some(lt) = rest.find('<') {
        if in_text {
            out.push_str(&unescape_xml(&rest[..lt]));
        }
        let Some(gt) = rest[lt..].find('>') else {
            break;
        };
        let tag = &rest[lt + 1..lt + gt];
        let closing = tag.starts_with('/');
        let name = tag
            .trim_start_matches('/')
            .split([' ', '/', '\t', '\n'])
            .next()
            .unwrap_or("");
        match name {
            "w:t" | "a:t" | "text:span" | "text:p" | "text:h"
                if !closing && !tag.ends_with('/') =>
            {
                in_text = true;
            }
            "w:t" | "a:t" | "text:span" if closing => in_text = name == "text:span",
            "w:p" | "a:p" | "text:p" | "text:h" if closing => {
                in_text = false;
                out.push('\n');
            }
            "w:tab" => out.push('\t'),
            "w:br" | "a:br" | "text:line-break" => out.push('\n'),
            _ => {}
        }
        rest = &rest[lt + gt + 1..];
    }
    out
}

/// A small HTML-to-text pass: drops scripts and styles, breaks lines at block
/// tags, and decodes entities. Good enough for search, not for layout.
pub fn html_to_text(html: &str) -> String {
    let mut out = String::new();
    let mut rest = html;
    let mut skip_until: Option<&str> = None;
    while let Some(lt) = rest.find('<') {
        if skip_until.is_none() {
            out.push_str(&unescape_xml(&rest[..lt]));
        }
        let Some(gt) = rest[lt..].find('>') else {
            break;
        };
        let tag = rest[lt + 1..lt + gt].to_lowercase();
        let name = tag
            .trim_start_matches('/')
            .split([' ', '/', '\t', '\n'])
            .next()
            .unwrap_or("")
            .to_string();
        if let Some(until) = skip_until {
            if tag.starts_with('/') && name == until {
                skip_until = None;
            }
        } else if !tag.starts_with('/') && (name == "script" || name == "style") {
            skip_until = Some(if name == "script" { "script" } else { "style" });
        } else if matches!(
            name.as_str(),
            "p" | "div"
                | "br"
                | "li"
                | "tr"
                | "h1"
                | "h2"
                | "h3"
                | "h4"
                | "h5"
                | "h6"
                | "section"
                | "article"
        ) {
            out.push('\n');
        }
        rest = &rest[lt + gt + 1..];
    }
    if skip_until.is_none() {
        out.push_str(&unescape_xml(rest));
    }
    out
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::Write;

    pub fn docx(paragraphs: &[&str]) -> Vec<u8> {
        let body: String = paragraphs
            .iter()
            .map(|p| format!("<w:p><w:r><w:t xml:space=\"preserve\">{p}</w:t></w:r></w:p>"))
            .collect();
        let xml = format!(
            "<?xml version=\"1.0\"?><w:document xmlns:w=\"http://schemas.openxmlformats.org/wordprocessingml/2006/main\"><w:body>{body}</w:body></w:document>"
        );
        zip_with(&[("word/document.xml", &xml)])
    }

    fn zip_with(files: &[(&str, &str)]) -> Vec<u8> {
        let mut w = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, content) in files {
            w.start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            w.write_all(content.as_bytes()).unwrap();
        }
        w.finish().unwrap().into_inner()
    }

    pub fn pdf(text: &str) -> Vec<u8> {
        use lopdf::content::{Content, Operation};
        use lopdf::{Document, Object, Stream, dictionary};
        let mut doc = Document::with_version("1.5");
        let pages_id = doc.new_object_id();
        let font_id = doc.add_object(
            dictionary! { "Type" => "Font", "Subtype" => "Type1", "BaseFont" => "Helvetica" },
        );
        let resources_id =
            doc.add_object(dictionary! { "Font" => dictionary! { "F1" => font_id } });
        let content = Content {
            operations: vec![
                Operation::new("BT", vec![]),
                Operation::new("Tf", vec!["F1".into(), 12.into()]),
                Operation::new("Td", vec![72.into(), 700.into()]),
                Operation::new("Tj", vec![Object::string_literal(text)]),
                Operation::new("ET", vec![]),
            ],
        };
        let content_id = doc.add_object(Stream::new(dictionary! {}, content.encode().unwrap()));
        let page_id = doc.add_object(
            dictionary! { "Type" => "Page", "Parent" => pages_id, "Contents" => content_id },
        );
        doc.objects.insert(
            pages_id,
            Object::Dictionary(dictionary! {
                "Type" => "Pages", "Kids" => vec![page_id.into()], "Count" => 1,
                "Resources" => resources_id, "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
            }),
        );
        let catalog_id = doc.add_object(dictionary! { "Type" => "Catalog", "Pages" => pages_id });
        doc.trailer.set("Root", catalog_id);
        let mut out = Vec::new();
        doc.save_to(&mut out).unwrap();
        out
    }

    #[test]
    fn word_documents() {
        let text = extract(
            "plan.docx",
            &docx(&["Q3 hiring plan", "Two engineers &amp; one designer"]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(text, "Q3 hiring plan\nTwo engineers & one designer");
    }

    #[test]
    fn powerpoint_slides_in_order() {
        let slide = |t: &str| {
            format!("<p:sld><p:txBody><a:p><a:r><a:t>{t}</a:t></a:r></a:p></p:txBody></p:sld>")
        };
        let bytes = zip_with(&[
            ("ppt/slides/slide10.xml", &slide("Ten")),
            ("ppt/slides/slide2.xml", &slide("Two")),
        ]);
        assert_eq!(extract("deck.pptx", &bytes).unwrap().unwrap(), "Two\nTen");
    }

    #[test]
    fn pdfs() {
        let text = extract(
            "contract.pdf",
            &pdf("Termination requires ninety days notice"),
        )
        .unwrap()
        .unwrap();
        assert!(
            text.contains("Termination requires ninety days notice"),
            "{text:?}"
        );
        assert!(extract("broken.pdf", b"%PDF-1.5 not really").is_err());
    }

    #[test]
    fn html_and_unknown() {
        let text = extract("a.html", b"<html><style>p{}</style><h1>Title</h1><p>Body &amp; more</p><script>x()</script></html>").unwrap().unwrap();
        assert_eq!(text, "Title\nBody & more");
        assert!(extract("photo.jpg", b"\xff\xd8").unwrap().is_none());
        assert!(supported("Report.PDF"));
    }

    #[test]
    fn entities() {
        assert_eq!(unescape_xml("a &lt;b&gt; &#65;&#x42; & c"), "a <b> AB & c");
    }
}

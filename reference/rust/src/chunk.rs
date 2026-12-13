//! Splits a document's text into overlapping passages.

pub const WORDS_PER_CHUNK: usize = 400;
pub const OVERLAP_WORDS: usize = 50;

/// Split `text` into passages of about `size` words with `overlap` words shared
/// between neighbours. Whitespace is normalised; empty text gives no passages.
pub fn chunk_words(text: &str, size: usize, overlap: usize) -> Vec<String> {
    assert!(size > overlap, "chunk size must exceed overlap");
    let words: Vec<&str> = text.split_whitespace().collect();
    if words.is_empty() {
        return Vec::new();
    }
    let step = size - overlap;
    let mut out = Vec::new();
    let mut start = 0;
    loop {
        let end = (start + size).min(words.len());
        out.push(words[start..end].join(" "));
        if end == words.len() {
            break;
        }
        start += step;
    }
    out
}

pub fn chunk(text: &str) -> Vec<String> {
    chunk_words(text, WORDS_PER_CHUNK, OVERLAP_WORDS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_text_is_one_chunk() {
        assert_eq!(chunk_words("a b  c\n d", 10, 2), vec!["a b c d"]);
    }

    #[test]
    fn long_text_overlaps() {
        let text = (0..25).map(|i| i.to_string()).collect::<Vec<_>>().join(" ");
        let chunks = chunk_words(&text, 10, 2);
        assert_eq!(chunks.len(), 3);
        assert!(chunks[0].ends_with("8 9"));
        assert!(chunks[1].starts_with("8 9"));
        assert!(chunks[2].ends_with("24"));
    }

    #[test]
    fn empty_text_has_no_chunks() {
        assert!(chunk_words("   ", 10, 2).is_empty());
    }
}

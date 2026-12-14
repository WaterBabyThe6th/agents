#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SseEvent {
    pub(crate) id: Option<String>,
    pub(crate) data: String,
}

#[derive(Debug, Default)]
pub(crate) struct SseDecoder {
    buffer: Vec<u8>,
    data_lines: Vec<String>,
    current_id: Option<String>,
}

impl SseDecoder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        self.buffer.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some(line) = self.next_line() {
            if let Some(event) = self.process_line(&line) {
                events.push(event);
            }
        }
        events
    }

    fn next_line(&mut self) -> Option<String> {
        let pos = self.buffer.iter().position(|&b| b == b'\n')?;
        let mut raw: Vec<u8> = self.buffer.drain(..=pos).collect();
        raw.pop();
        if raw.last() == Some(&b'\r') {
            raw.pop();
        }
        Some(String::from_utf8_lossy(&raw).into_owned())
    }

    fn process_line(&mut self, line: &str) -> Option<SseEvent> {
        if line.is_empty() {
            if self.data_lines.is_empty() {
                return None;
            }
            let data = std::mem::take(&mut self.data_lines).join("\n");
            return Some(SseEvent {
                id: self.current_id.take(),
                data,
            });
        }
        if line.starts_with(':') {
            return None;
        }
        let (field, val) = line
            .split_once(':')
            .map_or((line, ""), |(k, v)| (k, v.strip_prefix(' ').unwrap_or(v)));
        match field {
            "data" => self.data_lines.push(val.to_owned()),
            "id" if !val.contains('\0') => self.current_id = Some(val.to_owned()),
            _ => {}
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{SseDecoder, SseEvent};

    #[test]
    fn decodes_single_and_multiline_events() {
        let mut decoder = SseDecoder::new();
        let payload =
            b": keepalive\nid: evt-1\ndata: {\"a\":1}\n\ndata: line1\ndata:  line2\r\n\r\n";
        let events = decoder.push(payload);
        assert_eq!(
            events,
            vec![
                SseEvent {
                    id: Some("evt-1".to_string()),
                    data: "{\"a\":1}".to_string(),
                },
                SseEvent {
                    id: None,
                    data: "line1\n line2".to_string(),
                },
            ]
        );
    }

    #[test]
    fn handles_split_utf8_chunks_across_frames() {
        let mut decoder = SseDecoder::new();
        let full = "id: 42\ndata: {\"text\":\"你好世界\"}\n\n".as_bytes();
        let mut collected = Vec::new();
        for chunk in full.chunks(2) {
            collected.extend(decoder.push(chunk));
        }
        assert_eq!(
            collected,
            vec![SseEvent {
                id: Some("42".to_string()),
                data: "{\"text\":\"你好世界\"}".to_string(),
            }]
        );
    }

    #[test]
    fn ignores_empty_blocks_and_nul_ids() {
        let mut decoder = SseDecoder::new();
        let events = decoder.push(b"\n\nid: bad\0id\ndata: ok\n\n");
        assert_eq!(
            events,
            vec![SseEvent {
                id: None,
                data: "ok".to_string(),
            }]
        );
    }
}

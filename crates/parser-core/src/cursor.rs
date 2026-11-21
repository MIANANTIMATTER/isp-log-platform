//! A small forward-only token reader. It never panics and never backtracks.

/// Reads tokens from the front of a string.
#[derive(Debug, Clone, Copy)]
pub struct Cursor<'a> {
    rest: &'a str,
}

impl<'a> Cursor<'a> {
    /// Starts at the beginning of `input`.
    #[must_use]
    pub fn new(input: &'a str) -> Self {
        Self { rest: input }
    }

    /// The text not read yet.
    #[must_use]
    pub fn rest(&self) -> &'a str {
        self.rest
    }

    /// True when everything has been read.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    /// Consumes `prefix` if the remaining text starts with it.
    pub fn eat(&mut self, prefix: &str) -> bool {
        match self.rest.strip_prefix(prefix) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    /// Consumes bytes while `accept` is true. `accept` must only accept ASCII bytes, or accept
    /// every byte except some ASCII bytes, so the stop position is a character boundary.
    pub fn take_while(&mut self, accept: impl Fn(u8) -> bool) -> &'a str {
        let n = self.rest.bytes().take_while(|b| accept(*b)).count();
        self.split(n).unwrap_or("")
    }

    /// Consumes up to, but not including, the ASCII `delimiter`. `None` if it does not occur.
    pub fn take_until(&mut self, delimiter: u8) -> Option<&'a str> {
        let n = self.rest.bytes().position(|b| b == delimiter)?;
        self.split(n)
    }

    /// Consumes a run of non-whitespace bytes.
    pub fn take_token(&mut self) -> &'a str {
        self.take_while(|b| !b.is_ascii_whitespace())
    }

    /// Skips `n` bytes. Returns false, consuming nothing, if `n` is not a valid position.
    pub fn advance(&mut self, n: usize) -> bool {
        self.split(n).is_some()
    }

    fn split(&mut self, n: usize) -> Option<&'a str> {
        let (head, tail) = self.rest.split_at_checked(n)?;
        self.rest = tail;
        Some(head)
    }
}

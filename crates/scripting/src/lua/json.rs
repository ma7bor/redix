//! cjson library: deterministic JSON encode/decode with cjson.null sentinel.
use mlua::{Error, Lua, Result, Table, Value};
use std::collections::BTreeMap;

pub fn install(lua: &Lua, env: &Table) -> Result<()> {
    let cjson = lua.create_table()?;
    cjson.set("null", Value::NULL)?;
    cjson.set(
        "encode",
        lua.create_function(|_, value: Value| encode_value(&value).map_err(Error::runtime))?,
    )?;
    cjson.set(
        "decode",
        lua.create_function(|l, s: mlua::String| {
            let bytes = s.as_bytes();
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| Error::runtime("Expected value but found invalid UTF-8"))?;
            let mut p = Parser::new(text);
            p.skip_ws();
            let v = p.value(l)?;
            p.skip_ws();
            if !p.done() {
                return Err(Error::runtime(
                    "Expected value but found trailing characters",
                ));
            }
            Ok(v)
        })?,
    )?;
    env.set("cjson", cjson)
}

fn encode_value(v: &Value) -> std::result::Result<String, String> {
    let mut out = String::new();
    write_json(v, &mut out, 0)?;
    Ok(out)
}

fn escape_string(s: &[u8], out: &mut String) {
    out.push('"');
    let text = String::from_utf8_lossy(s);
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '/' => out.push_str("\\/"),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

fn write_json(v: &Value, out: &mut String, depth: usize) -> std::result::Result<(), String> {
    if depth > 128 {
        return Err("Cannot serialise, excessive nesting".into());
    }
    match v {
        Value::Nil => out.push_str("null"),
        Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Integer(i) => out.push_str(&i.to_string()),
        Value::Number(n) => {
            if !n.is_finite() {
                return Err("Cannot serialise number: must not be NaN or Inf".into());
            }
            if n.fract() == 0.0 && n.abs() < 1e15 {
                out.push_str(&format!("{}", *n as i64));
            } else {
                let mut s = format!("{}", n);
                if s.contains('.') {
                    while s.ends_with('0') {
                        s.pop();
                    }
                    if s.ends_with('.') {
                        s.pop();
                    }
                }
                out.push_str(&s);
            }
        }
        Value::String(s) => escape_string(&s.as_bytes(), out),
        Value::LightUserData(_) => out.push_str("null"),
        Value::Table(t) => {
            let len = t.raw_len();
            let mut all_array = true;
            let mut count = 0usize;
            for pair in t.pairs::<Value, Value>() {
                let (k, _) = pair.map_err(|e| e.to_string())?;
                count += 1;
                match k {
                    Value::Integer(i) if i >= 1 && (i as usize) <= len => {}
                    Value::Number(n) if n.fract() == 0.0 && n >= 1.0 && (n as usize) <= len => {}
                    _ => all_array = false,
                }
            }
            if all_array && count == len && len > 0 {
                out.push('[');
                for i in 1..=len {
                    if i > 1 {
                        out.push(',');
                    }
                    let x: Value = t.raw_get(i).map_err(|e| e.to_string())?;
                    write_json(&x, out, depth + 1)?;
                }
                out.push(']');
            } else if count == 0 {
                out.push_str("{}");
            } else {
                let mut entries: BTreeMap<String, Value> = BTreeMap::new();
                for pair in t.pairs::<Value, Value>() {
                    let (k, val) = pair.map_err(|e| e.to_string())?;
                    let key = match k {
                        Value::String(s) => s.to_string_lossy(),
                        Value::Integer(i) => i.to_string(),
                        Value::Number(n) => format!("{n}"),
                        _ => {
                            return Err(
                                "Cannot serialise table: table key must be string or number".into(),
                            );
                        }
                    };
                    entries.insert(key, val);
                }
                out.push('{');
                for (i, (k, val)) in entries.into_iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    escape_string(k.as_bytes(), out);
                    out.push(':');
                    write_json(&val, out, depth + 1)?;
                }
                out.push('}');
            }
        }
        other => {
            return Err(format!(
                "Cannot serialise {}: type not supported",
                other.type_name()
            ));
        }
    }
    Ok(())
}

struct Parser<'a> {
    b: &'a [u8],
    pos: usize,
}
impl<'a> Parser<'a> {
    fn new(s: &'a str) -> Self {
        Self {
            b: s.as_bytes(),
            pos: 0,
        }
    }
    fn done(&self) -> bool {
        self.pos >= self.b.len()
    }
    fn peek(&self) -> Option<u8> {
        self.b.get(self.pos).copied()
    }
    fn skip_ws(&mut self) {
        while self
            .peek()
            .is_some_and(|c| matches!(c, b' ' | b'\t' | b'\r' | b'\n'))
        {
            self.pos += 1;
        }
    }
    fn expect(&mut self, c: u8) -> Result<()> {
        if self.peek() == Some(c) {
            self.pos += 1;
            Ok(())
        } else {
            Err(Error::runtime(format!(
                "Expected character '{}'",
                c as char
            )))
        }
    }
    fn value(&mut self, lua: &Lua) -> Result<Value> {
        self.skip_ws();
        match self
            .peek()
            .ok_or_else(|| Error::runtime("Unexpected end of JSON"))?
        {
            b'n' => {
                self.literal(b"null")?;
                Ok(Value::NULL)
            }
            b't' => {
                self.literal(b"true")?;
                Ok(Value::Boolean(true))
            }
            b'f' => {
                self.literal(b"false")?;
                Ok(Value::Boolean(false))
            }
            b'"' => Ok(Value::String(lua.create_string(self.string()?)?)),
            b'[' => self.array(lua),
            b'{' => self.object(lua),
            b'-' | b'0'..=b'9' => self.number(),
            _ => Err(Error::runtime("Invalid JSON value")),
        }
    }
    fn literal(&mut self, lit: &[u8]) -> Result<()> {
        if self.b[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(Error::runtime("Invalid JSON literal"))
        }
    }
    fn string(&mut self) -> Result<Vec<u8>> {
        self.expect(b'"')?;
        let mut out = Vec::new();
        loop {
            let c = self
                .peek()
                .ok_or_else(|| Error::runtime("Unterminated JSON string"))?;
            self.pos += 1;
            match c {
                b'"' => break,
                b'\\' => {
                    let e = self
                        .peek()
                        .ok_or_else(|| Error::runtime("Unterminated escape"))?;
                    self.pos += 1;
                    match e {
                        b'"' => out.push(b'"'),
                        b'\\' => out.push(b'\\'),
                        b'/' => out.push(b'/'),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'n' => out.push(10),
                        b'r' => out.push(13),
                        b't' => out.push(9),
                        b'u' => {
                            let cp = self.hex4()?;
                            if (0xD800..=0xDBFF).contains(&cp)
                                && self.peek() == Some(b'\\')
                                && self.b.get(self.pos + 1) == Some(&b'u')
                            {
                                self.pos += 2;
                                let low = self.hex4()?;
                                let full =
                                    0x10000 + ((cp - 0xD800) << 10) + (low.wrapping_sub(0xDC00));
                                let ch = char::from_u32(full)
                                    .ok_or_else(|| Error::runtime("Invalid unicode escape"))?;
                                let mut buf = [0u8; 4];
                                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                            } else {
                                let ch = char::from_u32(cp)
                                    .ok_or_else(|| Error::runtime("Invalid unicode escape"))?;
                                let mut buf = [0u8; 4];
                                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                            }
                        }
                        _ => return Err(Error::runtime("Invalid escape character")),
                    }
                }
                c if c < 0x20 => return Err(Error::runtime("Unescaped control character")),
                c => out.push(c),
            }
        }
        Ok(out)
    }
    fn hex4(&mut self) -> Result<u32> {
        if self.pos + 4 > self.b.len() {
            return Err(Error::runtime("Invalid unicode escape"));
        }
        let s = std::str::from_utf8(&self.b[self.pos..self.pos + 4])
            .map_err(|_| Error::runtime("Invalid unicode escape"))?;
        let v = u32::from_str_radix(s, 16).map_err(|_| Error::runtime("Invalid unicode escape"))?;
        self.pos += 4;
        Ok(v)
    }
    fn number(&mut self) -> Result<Value> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.pos += 1;
        }
        let mut float = false;
        if self.peek() == Some(b'.') {
            float = true;
            self.pos += 1;
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        let s = std::str::from_utf8(&self.b[start..self.pos])
            .map_err(|_| Error::runtime("Invalid number"))?;
        if !float && let Ok(i) = s.parse::<i64>() {
            return Ok(Value::Integer(i));
        }
        let n = s
            .parse::<f64>()
            .map_err(|_| Error::runtime("Invalid number"))?;
        Ok(Value::Number(n))
    }
    fn array(&mut self, lua: &Lua) -> Result<Value> {
        self.expect(b'[')?;
        let t = lua.create_table()?;
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(Value::Table(t));
        }
        let mut i = 1;
        loop {
            let v = self.value(lua)?;
            t.raw_set(i, v)?;
            i += 1;
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(Error::runtime("Expected ',' or ']' in array")),
            }
        }
        Ok(Value::Table(t))
    }
    fn object(&mut self, lua: &Lua) -> Result<Value> {
        self.expect(b'{')?;
        let t = lua.create_table()?;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(Value::Table(t));
        }
        loop {
            self.skip_ws();
            let key = self.string()?;
            self.skip_ws();
            self.expect(b':')?;
            let v = self.value(lua)?;
            t.raw_set(lua.create_string(&key)?, v)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(Error::runtime("Expected ',' or '}' in object")),
            }
        }
        Ok(Value::Table(t))
    }
}

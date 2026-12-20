//! Dynamic access must be declared before evaluation. Never retry a script after writes.
use rr_commands::{Access, ScriptHost};
use rr_kernel::Key;
pub enum Scope<'a> {
    Enforced(&'a [Key<'a>]),
    Dynamic,
}
impl<'a> Scope<'a> {
    pub fn access(self) -> Access<'a> {
        match self {
            Self::Enforced(k) => Access::Known(k),
            Self::Dynamic => Access::Global,
        }
    }
}
pub trait Sandbox<H: ScriptHost> {
    fn eval(
        &mut self,
        host: &mut H,
        source: &[u8],
        scope: Scope<'_>,
    ) -> Result<H::Output, H::Error>;
}

mod lua;
pub use lua::{
    FunctionMeta, LibraryMeta, ScriptOptions, call_function, call_function_with, eval, eval_script,
    eval_script_with, validate_library, validate_library_with,
};
pub fn sha1_hex(data: &[u8]) -> String {
    let mut h: [u32; 5] = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5a827999u32),
                20..=39 => (b ^ c ^ d, 0x6ed9eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = String::new();
    for x in h {
        out.push_str(&format!("{x:08x}"));
    }
    out
}

//! Explicit server compatibility profile selection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum RedisCompat {
    #[default]
    V7_4_7 = 0,
    V8_12_0 = 1,
    V8_12_1 = 2,
    V8_12_2 = 3,
}
impl RedisCompat {
    pub const ALL: [Self; 4] = [Self::V7_4_7, Self::V8_12_0, Self::V8_12_1, Self::V8_12_2];
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            "7.4.7" => Some(Self::V7_4_7),
            "8.12.0" => Some(Self::V8_12_0),
            "8.12.1" => Some(Self::V8_12_1),
            "8.12.2" => Some(Self::V8_12_2),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::V7_4_7 => "7.4.7",
            Self::V8_12_0 => "8.12.0",
            Self::V8_12_1 => "8.12.1",
            Self::V8_12_2 => "8.12.2",
        }
    }
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::V7_4_7),
            1 => Some(Self::V8_12_0),
            2 => Some(Self::V8_12_1),
            3 => Some(Self::V8_12_2),
            _ => None,
        }
    }
    pub fn supports_8_12(self) -> bool {
        self >= Self::V8_12_0
    }
    pub fn supports_8_12_2(self) -> bool {
        self >= Self::V8_12_2
    }
}

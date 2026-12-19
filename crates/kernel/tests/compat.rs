use rr_kernel::RedisCompat;

#[test]
fn explicit_profiles_parse_and_order() {
    assert_eq!(RedisCompat::default(), RedisCompat::V7_4_7);
    for (text, expected) in [
        ("7.4.7", RedisCompat::V7_4_7),
        ("8.12.0", RedisCompat::V8_12_0),
        ("8.12.1", RedisCompat::V8_12_1),
        ("8.12.2", RedisCompat::V8_12_2),
    ] {
        let parsed = RedisCompat::parse(text).unwrap();
        assert_eq!(parsed, expected);
        assert_eq!(parsed.as_str(), text);
        assert_eq!(RedisCompat::from_u8(parsed as u8), Some(parsed));
    }
    assert!(RedisCompat::parse("8.12").is_none());
    assert!(RedisCompat::parse("7.4.6").is_none());
    assert!(!RedisCompat::V7_4_7.supports_8_12());
    assert!(RedisCompat::V8_12_0.supports_8_12());
    assert!(!RedisCompat::V8_12_1.supports_8_12_2());
    assert!(RedisCompat::V8_12_2.supports_8_12_2());
}

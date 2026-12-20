#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    #[test]
    fn demo_flaky() {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_micros();
        assert_eq!(nanos % 2, 0, "demo_flaky")
    }
}
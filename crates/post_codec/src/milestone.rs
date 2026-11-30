use crate::row::Flag;

pub fn valid_count() -> String {
    let both = Flag::IsCount.bit() | Flag::Valid.bit();
    format!("bitAnd(flags, {both}) = {both}")
}

pub fn shown_count() -> String {
    format!(
        "trimBoth(multiIf(bitAnd(flags, {}) != 0, '', bitAnd(flags, {}) != 0, rawCountRaw, countContent))",
        Flag::RawCountNull.bit(),
        Flag::RawCountRaw.bit(),
    )
}

pub fn typed_count() -> String {
    format!("replaceRegexpAll({}, '[,_ ]', '')", shown_count())
}

pub fn displayed_number() -> String {
    format!("toInt64OrNull({})", typed_count())
}

pub fn milestone_number(reset: bool) -> String {
    if reset {
        displayed_number()
    } else {
        "validCountNumber".into()
    }
}

pub fn lands_on_get(number: &str, ahead: i64, get_size: i64, offset: i64) -> String {
    let n = format!("({number} + {ahead})");
    if get_size <= 0 {
        "0".into()
    } else if offset == 0 {
        format!("{n} % {get_size} = 0")
    } else {
        format!("{n} > {offset} AND ({n} - {offset}) % {get_size} = 0")
    }
}

pub const PALINDROME: &str =
    "validCountNumber >= 10 AND toString(validCountNumber) = reverse(toString(validCountNumber))";

pub const REPDIGIT: &str = "validCountNumber >= 11 AND validCountNumber < 1000000000000000000 \
     AND toString(validCountNumber) = repeat(substring(toString(validCountNumber), 1, 1), length(toString(validCountNumber)))";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gets_use_a_constant_modulo_shifted_by_the_offset() {
        assert_eq!(lands_on_get("n", 0, 1000, 0), "(n + 0) % 1000 = 0");
        assert_eq!(
            lands_on_get("n", 1, 100, 50),
            "(n + 1) > 50 AND ((n + 1) - 50) % 100 = 0"
        );
        assert_eq!(lands_on_get("n", 0, 0, 0), "0");
    }

    #[test]
    fn reset_threads_read_the_displayed_number() {
        assert_eq!(milestone_number(false), "validCountNumber");
        assert!(milestone_number(true).contains("countContent"));
    }
}

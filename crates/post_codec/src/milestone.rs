use crate::row::Flag;

pub fn valid_count() -> String {
    let both = Flag::IsCount.bit() | Flag::Valid.bit();
    format!("bitAnd(flags, {both}) = {both}")
}

fn typed_text() -> String {
    format!(
        "multiIf(bitAnd(flags, {}) != 0, '', bitAnd(flags, {}) != 0, rawCountRaw, countContent)",
        Flag::RawCountNull.bit(),
        Flag::RawCountRaw.bit(),
    )
}

pub fn shown_count() -> String {
    format!("trimBoth({})", typed_text())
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

pub fn palindrome() -> String {
    let t = typed_text();
    format!("(length({t}) > 0 AND {t} = reverseUTF8({t}))")
}

pub fn repdigit() -> String {
    let t = typed_text();
    format!(
        "(ifNull(toUInt64OrNull({t}) < 10, 0) OR (lengthUTF8({t}) > 1 AND replaceAll({t}, substringUTF8({t}, 1, 1), '') = ''))"
    )
}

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
    fn palindromes_and_repdigits_read_the_typed_text() {
        assert!(palindrome().contains("reverseUTF8(multiIf("));
        assert!(repdigit().contains("toUInt64OrNull(multiIf("));
        assert!(!palindrome().contains("validCountNumber") && !repdigit().contains("validCountNumber"));
    }

    #[test]
    fn reset_threads_read_the_displayed_number() {
        assert_eq!(milestone_number(false), "validCountNumber");
        assert!(milestone_number(true).contains("countContent"));
    }
}

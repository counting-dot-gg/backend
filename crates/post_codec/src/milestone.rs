use crate::row::Flag;

pub fn valid_count() -> String {
    let both = Flag::IsCount.bit() | Flag::Valid.bit();
    format!("bitAnd(flags, {both}) = {both}")
}

pub fn typed_text() -> String {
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
        format!("{n} > 0 AND {n} % {get_size} = 0")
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub get_size: i64,
    pub offset: i64,
    pub reset: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Hits {
    pub get: bool,
    pub assist: bool,
    pub palindrome: bool,
    pub repdigit: bool,
}

pub fn displayed(typed: &str) -> Option<i64> {
    let digits: String = typed
        .trim_matches(' ')
        .chars()
        .filter(|c| !matches!(c, ',' | '_' | ' '))
        .collect();
    digits.parse().ok()
}

pub fn lands(number: i64, ahead: i64, get_size: i64, offset: i64) -> bool {
    let n = number + ahead;
    if get_size <= 0 {
        false
    } else if offset == 0 {
        n > 0 && n % get_size == 0
    } else {
        n > offset && (n - offset) % get_size == 0
    }
}

pub fn is_palindrome(typed: &str) -> bool {
    !typed.is_empty() && typed.chars().eq(typed.chars().rev())
}

pub fn is_repdigit(typed: &str) -> bool {
    if typed.parse::<u64>().is_ok_and(|n| n < 10) {
        return true;
    }
    let mut chars = typed.chars();
    match chars.next() {
        Some(first) => typed.chars().count() > 1 && chars.all(|c| c == first),
        None => false,
    }
}

pub fn hits(shape: &Shape, typed: &str, valid_count_number: Option<i64>) -> Hits {
    let number = if shape.reset {
        displayed(typed)
    } else {
        valid_count_number
    };
    let lands_at = |ahead| number.is_some_and(|n| lands(n, ahead, shape.get_size, shape.offset));
    Hits {
        get: lands_at(0),
        assist: lands_at(1),
        palindrome: is_palindrome(typed),
        repdigit: is_repdigit(typed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_rules_follow_the_sql_edge_cases() {
        assert_eq!(displayed(" 1,000_000 "), Some(1_000_000));
        assert_eq!(displayed("+5"), Some(5));
        assert_eq!(displayed("-5"), Some(-5));
        assert_eq!(displayed("\t5"), None);
        assert_eq!(displayed(""), None);
        assert!(is_palindrome("12321") && is_palindrome("a") && !is_palindrome("") && !is_palindrome("12"));
        assert!(is_palindrome("éxé"));
        assert!(is_repdigit("7") && is_repdigit("+7") && is_repdigit("07") && is_repdigit("aaa") && is_repdigit("777"));
        assert!(
            !is_repdigit("") && !is_repdigit("x") && !is_repdigit("-0") && !is_repdigit("12") && !is_repdigit(" 7")
        );
        assert!(lands(1000, 0, 1000, 0) && lands(999, 1, 1000, 0) && !lands(5, 0, 0, 0));
        assert!(lands(150, 0, 100, 50) && !lands(50, 0, 100, 50));
    }

    #[test]
    fn hits_read_the_displayed_number_on_reset_threads() {
        let plain = Shape {
            get_size: 1000,
            offset: 0,
            reset: false,
        };
        let reset = Shape { reset: true, ..plain };
        assert_eq!(
            hits(&plain, "xy", Some(2000)),
            Hits {
                get: true,
                ..Hits::default()
            }
        );
        assert!(hits(&plain, "1,999", Some(1999)).assist);
        assert!(hits(&reset, "3,000", Some(7)).get);
        assert!(!hits(&reset, "abc", Some(3000)).get);
    }

    #[test]
    fn gets_use_a_constant_modulo_shifted_by_the_offset() {
        assert_eq!(lands_on_get("n", 0, 1000, 0), "(n + 0) > 0 AND (n + 0) % 1000 = 0");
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

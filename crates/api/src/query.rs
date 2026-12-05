use crate::config::PostSearch;
use crate::search::{Params, number_array, run, string_array};
use anyhow::{Context, Result, bail};
use post_codec::Flag;

pub const MAX_DIMS: usize = 2;
pub const DEFAULT_LIMIT: u32 = 25;
pub const MAX_LIMIT: u32 = 10_000;
pub const MAX_TIME_ROWS: u32 = 10_000;
pub const MAX_POINTS_PER_SERIES: u32 = 4_000;
pub const DEFAULT_SERIES: u32 = 8;
pub const MAX_SERIES: u32 = 20;
pub(crate) const LOCAL_TIME: &str = "toDateTime(intDiv(tsUs, 1000000), 'America/New_York')";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Measure {
    Posts,
    Counts,
    Mistakes,
    Comments,
    Counters,
    Together,
    RollTime,
    Seconds,
    ReplyTime,
    ReplyAverage,
    MistakeRate,
}

const REPLY_CAP_MS: u32 = 600_000;

impl Measure {
    pub fn zero_is_absent(self) -> bool {
        matches!(
            self,
            Measure::Posts
                | Measure::Counts
                | Measure::Mistakes
                | Measure::Comments
                | Measure::Counters
                | Measure::Together
                | Measure::Seconds
        )
    }

    pub fn parse(s: Option<&str>) -> Measure {
        match s {
            Some("posts") => Measure::Posts,
            Some("mistakes") => Measure::Mistakes,
            Some("comments") => Measure::Comments,
            Some("counters") => Measure::Counters,
            Some("together") => Measure::Together,
            Some("rollTime") => Measure::RollTime,
            Some("seconds") => Measure::Seconds,
            Some("replyTime") => Measure::ReplyTime,
            Some("replyAverage") => Measure::ReplyAverage,
            Some("mistakeRate") => Measure::MistakeRate,
            _ => Measure::Counts,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Measure::Posts => "posts",
            Measure::Counts => "counts",
            Measure::Mistakes => "mistakes",
            Measure::Comments => "comments",
            Measure::Counters => "counters",
            Measure::Together => "together",
            Measure::RollTime => "rollTime",
            Measure::Seconds => "seconds",
            Measure::ReplyTime => "replyTime",
            Measure::ReplyAverage => "replyAverage",
            Measure::MistakeRate => "mistakeRate",
        }
    }

    fn sql(self) -> String {
        let is_count = Flag::IsCount.bit();
        let valid = Flag::Valid.bit();
        match self {
            Measure::Posts => "count()".into(),
            Measure::Counts => format!("countIf(bitAnd(flags, {}) = {})", is_count | valid, is_count | valid),
            Measure::Mistakes => format!("countIf(bitAnd(flags, {}) = {is_count})", is_count | valid),
            Measure::Comments => format!("countIf(bitAnd(flags, {}) != 0)", Flag::HasComment.bit()),
            Measure::Counters => "uniqExact(authorId)".into(),
            Measure::Together => "sum(n)".into(),
            Measure::RollTime => "max(id)".into(),
            Measure::Seconds => "uniqExact(intDiv(tsUs, 1000000)) * 1000".into(),
            Measure::ReplyTime => format!(
                "toUInt64(ifNotFinite(quantileBFloat16If(0.5)(gapMs, bitAnd(flags, {both}) = {both} AND gapMs <= {REPLY_CAP_MS}), 0))",
                both = is_count | valid
            ),
            Measure::ReplyAverage => format!(
                "toUInt64(ifNotFinite(avgIf(gapMs, bitAnd(flags, {both}) = {both} AND gapMs <= {REPLY_CAP_MS}), 0))",
                both = is_count | valid
            ),
            Measure::MistakeRate => format!(
                "toUInt64(round(1000000 * countIf(bitAnd(flags, {both}) = {is_count}) / greatest(countIf(bitAnd(flags, {is_count}) != 0), 1)))",
                both = is_count | valid
            ),
        }
    }

    pub fn reads_replies(self) -> bool {
        matches!(self, Measure::ReplyTime | Measure::ReplyAverage | Measure::MistakeRate)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Dim {
    Counter,
    Thread,
    Year,
    Month,
    Week,
    Day,
    Hour,
    HourOfDay,
    Weekday,
    SplitPlace,
    GetPlace,
    Range,
    Partner,
    Pair,
}

pub const RANGE_SIZES: [i64; 4] = [1_000, 10_000, 100_000, 1_000_000];
pub const DEFAULT_RANGE: i64 = 1_000;

impl Dim {
    pub fn parse(s: &str) -> Option<Dim> {
        Some(match s {
            "counter" => Dim::Counter,
            "thread" => Dim::Thread,
            "year" => Dim::Year,
            "month" => Dim::Month,
            "week" => Dim::Week,
            "day" => Dim::Day,
            "hour" => Dim::Hour,
            "hourOfDay" => Dim::HourOfDay,
            "weekday" => Dim::Weekday,
            "splitPlace" => Dim::SplitPlace,
            "getPlace" => Dim::GetPlace,
            "range" => Dim::Range,
            "partner" => Dim::Partner,
            "pair" => Dim::Pair,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Dim::Counter => "counter",
            Dim::Thread => "thread",
            Dim::Year => "year",
            Dim::Month => "month",
            Dim::Week => "week",
            Dim::Day => "day",
            Dim::Hour => "hour",
            Dim::HourOfDay => "hourOfDay",
            Dim::Weekday => "weekday",
            Dim::SplitPlace => "splitPlace",
            Dim::GetPlace => "getPlace",
            Dim::Range => "range",
            Dim::Partner => "partner",
            Dim::Pair => "pair",
        }
    }

    fn sql(self) -> String {
        match self {
            Dim::Counter => "authorUUID".into(),
            Dim::Thread => "threadId".into(),
            Dim::Year => format!("toYear({LOCAL_TIME})"),
            Dim::Month => format!("toStartOfMonth({LOCAL_TIME})"),
            Dim::Week => format!("toStartOfWeek({LOCAL_TIME}, 0)"),
            Dim::Day => format!("toDate({LOCAL_TIME})"),
            Dim::Hour => format!("toStartOfHour({LOCAL_TIME})"),
            Dim::HourOfDay => format!("toHour({LOCAL_TIME})"),
            Dim::Weekday => format!("toDayOfWeek({LOCAL_TIME})"),
            Dim::SplitPlace => place_sql("split_sizes"),
            Dim::GetPlace => place_sql("get_sizes"),
            Dim::Range => "intDiv(validCountNumber, {range:Int64}) * {range:Int64}".into(),
            Dim::Partner | Dim::Pair => "authorUUID".into(),
        }
    }

    pub fn is_place(self) -> bool {
        matches!(self, Dim::SplitPlace | Dim::GetPlace)
    }

    fn rollup_sql(self) -> Option<String> {
        Some(match self {
            Dim::Counter => "authorUUID".into(),
            Dim::Thread => "threadId".into(),
            Dim::Year => "toYear(hour)".into(),
            Dim::Month => "toStartOfMonth(hour)".into(),
            Dim::Week => "toStartOfWeek(hour, 0)".into(),
            Dim::Day => "toDate(hour)".into(),
            Dim::Hour => "hour".into(),
            Dim::HourOfDay => "toHour(hour)".into(),
            Dim::Weekday => "toDayOfWeek(hour)".into(),
            _ => return None,
        })
    }

    fn partner_sql(self) -> Option<String> {
        Some(match self {
            Dim::Counter => "me".into(),
            Dim::Partner => "other".into(),
            Dim::Pair => "concat(toString(least(me, other)), '|', toString(greatest(me, other)))".into(),
            Dim::Thread => "threadId".into(),
            Dim::Year => "toYear(day)".into(),
            Dim::Month => "toStartOfMonth(day)".into(),
            Dim::Week => "toStartOfWeek(day, 0)".into(),
            Dim::Day => "day".into(),
            Dim::Weekday => "toDayOfWeek(day)".into(),
            _ => return None,
        })
    }

    pub fn is_entity(self) -> bool {
        matches!(self, Dim::Counter | Dim::Thread | Dim::Partner | Dim::Pair)
    }

    pub fn is_person(self) -> bool {
        matches!(self, Dim::Counter | Dim::Partner)
    }

    pub fn lists_people(self) -> bool {
        matches!(self, Dim::Counter | Dim::Partner | Dim::Pair)
    }

    pub fn is_numeric(self) -> bool {
        matches!(self, Dim::Range)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Pattern {
    Palindrome,
    Repdigit,
    Straight,
    EndsWith(String),
    Contains(String),
    MultipleOf(i64),
    Get,
    Assist,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Milestone {
    pub thread: i64,
    pub get_size: i64,
    pub offset: i64,
    pub reset: bool,
}

fn digit_arg(arg: &str) -> Option<String> {
    (!arg.is_empty() && arg.len() <= 18 && arg.chars().all(|c| c.is_ascii_digit())).then(|| arg.to_owned())
}

impl Pattern {
    pub fn parse(kind: Option<&str>, arg: Option<&str>) -> Option<Pattern> {
        let arg = arg.map(str::trim).unwrap_or_default();
        match kind? {
            "palindrome" => Some(Pattern::Palindrome),
            "repdigit" => Some(Pattern::Repdigit),
            "straight" => Some(Pattern::Straight),
            "endsWith" => digit_arg(arg).map(Pattern::EndsWith),
            "contains" => digit_arg(arg).map(Pattern::Contains),
            "multipleOf" => arg.parse::<i64>().ok().filter(|n| *n >= 2).map(Pattern::MultipleOf),
            "get" => Some(Pattern::Get),
            "assist" => Some(Pattern::Assist),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Sort {
    ValueDesc,
    ValueAsc,
    KeyAsc,
    KeyDesc,
}

impl Sort {
    pub fn parse(s: Option<&str>, dims: &[Dim]) -> Sort {
        match s {
            Some("valueAsc") => Sort::ValueAsc,
            Some("valueDesc") => Sort::ValueDesc,
            Some("keyAsc") => Sort::KeyAsc,
            Some("keyDesc") => Sort::KeyDesc,
            _ if dims.first().is_some_and(|d| !d.is_entity()) => Sort::KeyAsc,
            _ => Sort::ValueDesc,
        }
    }

    fn sql(self, dims: usize) -> String {
        let keys: Vec<String> = (1..=dims).map(|i| format!("k{i}")).collect();
        let by = |dir: &str| keys.iter().map(|k| format!("{k} {dir}")).collect::<Vec<_>>().join(", ");
        match self {
            Sort::ValueDesc => [vec!["v DESC".to_owned()], keys].concat().join(", "),
            Sort::ValueAsc => [vec!["v ASC".to_owned()], keys].concat().join(", "),
            Sort::KeyAsc => by("ASC"),
            Sort::KeyDesc => by("DESC"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Query {
    pub measure: Measure,
    pub dims: Vec<Dim>,
    pub threads: Vec<i64>,
    pub authors: Vec<String>,
    pub excluded: Vec<String>,
    pub from_us: Option<u64>,
    pub to_us: Option<u64>,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub pattern: Option<Pattern>,
    pub sort: Sort,
    pub limit: u32,
    pub series: u32,
    pub range: i64,
    pub author_ids: Vec<i64>,
    pub excluded_ids: Vec<i64>,
    pub roll: i64,
    pub milestones: Vec<Milestone>,
    pub places: Vec<Place>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Place {
    pub thread: i64,
    pub split: i64,
    pub get: i64,
    pub offset: i64,
}

fn shape_of(array: &str, default: i64) -> String {
    format!("transform(threadId, {{place_threads:Array(UInt16)}}, {{{array}:Array(Int64)}}, toInt64({default}))")
}

fn place_sql(sizes: &str) -> String {
    format!(
        "((target - {} - 1) % {}) + 1",
        shape_of("place_offsets", 0),
        shape_of(sizes, 1)
    )
}

pub fn uses_replies(q: &Query) -> bool {
    q.measure.reads_replies() || q.dims.iter().any(|d| d.is_place())
}

fn place_conditions(q: &Query, conds: &mut Vec<String>, params: &mut Params) {
    if !q.dims.iter().any(|d| d.is_place()) {
        return;
    }
    let column = |f: fn(&Place) -> i64| number_array(&q.places.iter().map(f).collect::<Vec<_>>());
    params.push(("param_place_threads", column(|p| p.thread)));
    params.push(("param_place_offsets", column(|p| p.offset)));
    params.push(("param_split_sizes", column(|p| p.split)));
    params.push(("param_get_sizes", column(|p| p.get)));
    conds.push("has({place_threads:Array(UInt16)}, threadId)".into());
    conds.push(format!("target > {}", shape_of("place_offsets", 0)));
    if q.dims.contains(&Dim::GetPlace) {
        conds.push(format!("{} > 0", shape_of("get_sizes", 0)));
    }
}

pub const ROLL_SIZES: [i64; 5] = [100, 1_000, 10_000, 100_000, 1_000_000];
pub const DEFAULT_ROLL: i64 = 1_000;

#[derive(Debug, PartialEq, Eq)]
pub enum Invalid {
    TooManyDims,
    RepeatedDim,
    CountersByCounter,
    MistakesByNumber,
    PartnerShape,
    RollShape,
    SecondsShape,
    ReplyShape,
}

pub fn validate(q: &Query) -> Result<(), Invalid> {
    if q.dims.len() > MAX_DIMS {
        return Err(Invalid::TooManyDims);
    }
    if q.dims.len() == 2 && q.dims[0] == q.dims[1] {
        return Err(Invalid::RepeatedDim);
    }
    if q.measure == Measure::Counters && q.dims.contains(&Dim::Counter) {
        return Err(Invalid::CountersByCounter);
    }
    let numbered = q.min.is_some() || q.max.is_some() || q.pattern.is_some() || q.dims.iter().any(|d| d.is_numeric());
    if q.measure == Measure::Mistakes && numbered {
        return Err(Invalid::MistakesByNumber);
    }
    if q.measure == Measure::RollTime {
        let one_axis = match q.dims.as_slice() {
            [] => true,
            [d] => !d.is_entity() && !d.is_place() && !matches!(d, Dim::HourOfDay | Dim::Weekday),
            _ => false,
        };
        if q.threads.len() != 1 || !one_axis || q.pattern.is_some() {
            return Err(Invalid::RollShape);
        }
    }
    if q.measure == Measure::Seconds
        && milestone_column(q).is_none()
        && (q.authors.len() != 1 || q.dims.iter().any(|d| d.is_entity() || d.is_numeric() || d.is_place()))
    {
        return Err(Invalid::SecondsShape);
    }
    if uses_replies(q)
        && (matches!(q.measure, Measure::RollTime | Measure::Together | Measure::Seconds)
            || matches!(q.pattern, Some(Pattern::Get | Pattern::Assist)))
    {
        return Err(Invalid::ReplyShape);
    }
    let partnered = q.dims.iter().any(|d| matches!(d, Dim::Partner | Dim::Pair));
    if q.measure == Measure::Together {
        let pair_with_person = q.dims.contains(&Dim::Pair) && q.dims.iter().any(|d| d.is_person());
        if numbered || pair_with_person || q.dims.iter().any(|d| d.partner_sql().is_none()) {
            return Err(Invalid::PartnerShape);
        }
    } else if partnered {
        return Err(Invalid::PartnerShape);
    }
    Ok(())
}

pub fn row_limit(q: &Query) -> u32 {
    let time_only = !q.dims.is_empty() && q.dims.iter().all(|d| !d.is_entity());
    if split_series(q).is_some() {
        MAX_TIME_ROWS.max(q.series.clamp(1, MAX_SERIES) * MAX_POINTS_PER_SERIES)
    } else if time_only {
        MAX_TIME_ROWS
    } else {
        q.limit.clamp(1, MAX_LIMIT)
    }
}

fn split_series(q: &Query) -> Option<Dim> {
    match q.dims.as_slice() {
        [a, b] if a.is_entity() != b.is_entity() => Some(if a.is_entity() { *a } else { *b }),
        _ => None,
    }
}

pub(crate) fn straights() -> Vec<i64> {
    let mut out = Vec::new();
    for len in 3..=10usize {
        for start in 0..=(10 - len) {
            let up: String = (start..start + len).map(|d| char::from(b'0' + d as u8)).collect();
            let down: String = up.chars().rev().collect();
            for s in [up, down] {
                if !s.starts_with('0') {
                    out.push(s.parse().unwrap_or_default());
                }
            }
        }
    }
    out.sort_unstable();
    out
}

fn number_conditions(q: &Query, conds: &mut Vec<String>, params: &mut Params) {
    let numbered = q.min.is_some() || q.max.is_some() || q.pattern.is_some() || q.dims.iter().any(|d| d.is_numeric());
    if q.dims.contains(&Dim::Range) {
        params.push(("param_range", q.range.to_string()));
    }
    if !numbered {
        return;
    }
    let valid_count = Flag::IsCount.bit() | Flag::Valid.bit();
    conds.push(format!("bitAnd(flags, {valid_count}) = {valid_count}"));
    let on_post = post_source(q) == "post";
    if let Some(min) = q.min {
        conds.push("validCountNumber >= {min:Int64}".into());
        if on_post {
            conds.push("pos >= {min:Int64}".into());
        }
        params.push(("param_min", min.to_string()));
    }
    if let Some(max) = q.max {
        conds.push("validCountNumber <= {max:Int64}".into());
        if on_post {
            conds.push("pos <= {max:Int64}".into());
        }
        params.push(("param_max", max.to_string()));
    }
    match &q.pattern {
        None => {}
        Some(Pattern::Palindrome) => conds.push(post_codec::milestone::palindrome()),
        Some(Pattern::Repdigit) => conds.push(post_codec::milestone::repdigit()),
        Some(Pattern::Straight) => {
            conds.push("validCountNumber IN {straights:Array(Int64)}".into());
            params.push(("param_straights", number_array(&straights())));
        }
        Some(Pattern::Contains(digits)) => {
            conds.push("position(toString(validCountNumber), {digits:String}) > 0".into());
            params.push(("param_digits", digits.clone()));
        }
        Some(Pattern::EndsWith(suffix)) => {
            conds.push("endsWith(toString(validCountNumber), {suffix:String})".into());
            params.push(("param_suffix", suffix.clone()));
        }
        Some(Pattern::MultipleOf(n)) => {
            conds.push("validCountNumber % {multiple:Int64} = 0".into());
            params.push(("param_multiple", n.to_string()));
        }
        Some(Pattern::Get | Pattern::Assist) => {}
    }
}

const POST_COLUMNS: &str = "threadId, id, tsUs, flags, validCountNumber, thread, authorId, authorUUID";

fn displayed_number() -> String {
    post_codec::milestone::displayed_number()
}

fn get_shapes(milestones: &[&Milestone]) -> Vec<((i64, i64), Vec<i64>)> {
    let mut shapes: Vec<((i64, i64), Vec<i64>)> = Vec::new();
    for m in milestones.iter().filter(|m| m.get_size > 0) {
        let key = (m.get_size, m.offset);
        match shapes.iter_mut().find(|(k, _)| *k == key) {
            Some((_, ids)) => ids.push(m.thread),
            None => shapes.push((key, vec![m.thread])),
        }
    }
    shapes
}

fn get_branches(number: &str, ahead: i64, milestones: &[&Milestone]) -> Vec<String> {
    let n = format!("({number} + {ahead})");
    get_shapes(milestones)
        .into_iter()
        .map(|((size, offset), ids)| {
            let ids = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(", ");
            let lands = if offset == 0 {
                format!("{n} % {size} = 0")
            } else {
                format!("{n} > {offset} AND ({n} - {offset}) % {size} = 0")
            };
            format!("SELECT {POST_COLUMNS} FROM post WHERE threadId IN ({ids}) AND {lands}")
        })
        .collect()
}

fn milestone_ahead(q: &Query) -> Option<i64> {
    match q.pattern {
        Some(Pattern::Get) => Some(0),
        Some(Pattern::Assist) => Some(1),
        _ => None,
    }
}

fn post_source(q: &Query) -> String {
    if uses_replies(q) {
        return "post_reply".into();
    }
    let Some(ahead) = milestone_ahead(q) else {
        return "post".into();
    };
    let (reset, counted): (Vec<&Milestone>, Vec<&Milestone>) = q.milestones.iter().partition(|m| m.reset);
    let branches = [
        get_branches("validCountNumber", ahead, &counted),
        get_branches(&displayed_number(), ahead, &reset),
    ]
    .concat();
    if branches.is_empty() {
        return format!("(SELECT {POST_COLUMNS} FROM post WHERE 0)");
    }
    format!("({})", branches.join(" UNION ALL "))
}

fn where_clause(q: &Query) -> (String, Params) {
    let mut conds = vec![
        "threadId IN {threads:Array(UInt16)}".to_owned(),
        format!("bitAnd(flags, {}) = 0", Flag::Deleted.bit()),
    ];
    let mut params: Params = vec![("param_threads", number_array(&q.threads))];
    if !q.authors.is_empty() {
        conds.push("authorUUID IN {authors:Array(String)}".into());
        params.push(("param_authors", string_array(&q.authors)));
    }
    if !q.excluded.is_empty() {
        conds.push("authorUUID NOT IN {excluded:Array(String)}".into());
        params.push(("param_excluded", string_array(&q.excluded)));
    }
    if let Some(from) = q.from_us {
        conds.push("tsUs >= {from:UInt64}".into());
        params.push(("param_from", from.to_string()));
    }
    if let Some(to) = q.to_us {
        conds.push("tsUs < {to:UInt64}".into());
        params.push(("param_to", to.to_string()));
    }
    number_conditions(q, &mut conds, &mut params);
    place_conditions(q, &mut conds, &mut params);
    (conds.join(" AND "), params)
}

fn assemble(q: &Query, from: &str, where_sql: &str, key: impl Fn(Dim) -> String) -> String {
    let keys: Vec<String> = q
        .dims
        .iter()
        .enumerate()
        .map(|(i, d)| format!("{} AS k{}", key(*d), i + 1))
        .collect();
    let select = [keys, vec![format!("{} AS v", q.measure.sql())]].concat().join(", ");
    let (group, order) = if q.dims.is_empty() {
        (String::new(), String::new())
    } else {
        let ks = (1..=q.dims.len())
            .map(|i| format!("k{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!(
                " GROUP BY {ks}{}",
                if q.measure.zero_is_absent() {
                    " HAVING v > 0"
                } else {
                    ""
                }
            ),
            format!(" ORDER BY {}", q.sort.sql(q.dims.len())),
        )
    };
    format!(
        "SELECT {select} FROM {from} WHERE {where_sql}{group}{order} LIMIT {} FORMAT TSV",
        row_limit(q) + 1
    )
}

const PARTNERS_ONE_WAY: &str =
    "(SELECT day, threadId, authorId AS me, partnerId AS other, n FROM partner_day FINAL WHERE authorId != partnerId)";
const PARTNERS_BOTH_WAYS: &str = "(SELECT day, threadId, authorId AS me, partnerId AS other, n FROM partner_day FINAL \
     WHERE authorId != partnerId UNION ALL SELECT day, threadId, partnerId AS me, authorId AS other, n FROM partner_day FINAL \
     WHERE authorId != partnerId)";
const ZONE_DAY: &str = "toDate(toDateTime(intDiv({{}:UInt64}, 1000000), 'America/New_York'))";

fn zone_day(param: &str) -> String {
    ZONE_DAY.replace("{}", param)
}

fn partner_sql(q: &Query, top_only: bool) -> (String, Params) {
    let both = q.dims.iter().any(|d| d.is_person());
    let from = if both { PARTNERS_BOTH_WAYS } else { PARTNERS_ONE_WAY };
    let mut conds = vec!["threadId IN {threads:Array(UInt16)}".to_owned()];
    let mut params: Params = vec![("param_threads", number_array(&q.threads))];
    if !q.author_ids.is_empty() {
        conds.push(if both {
            "me IN {aids:Array(UInt32)}".into()
        } else {
            "(me IN {aids:Array(UInt32)} OR other IN {aids:Array(UInt32)})".into()
        });
        params.push(("param_aids", number_array(&q.author_ids)));
    }
    if !q.excluded_ids.is_empty() {
        conds.push("me NOT IN {xids:Array(UInt32)} AND other NOT IN {xids:Array(UInt32)}".into());
        params.push(("param_xids", number_array(&q.excluded_ids)));
    }
    if let Some(f) = q.from_us {
        conds.push(format!("day >= {}", zone_day("from")));
        params.push(("param_from", f.to_string()));
    }
    if let Some(t) = q.to_us {
        conds.push(format!("day < {}", zone_day("to")));
        params.push(("param_to", t.to_string()));
    }
    let mut where_sql = conds.join(" AND ");
    if let Some(entity) = split_series(q).filter(|_| top_only) {
        let k = entity.partner_sql().unwrap_or_default();
        where_sql = format!(
            "{where_sql} AND {k} IN (SELECT {k} FROM {from} WHERE {where_sql} GROUP BY {k} ORDER BY sum(n) DESC LIMIT {{series:UInt32}})"
        );
        params.push(("param_series", q.series.clamp(1, MAX_SERIES).to_string()));
    }
    (
        assemble(q, from, &where_sql, |d| d.partner_sql().unwrap_or_default()),
        params,
    )
}

macro_rules! live_hours {
    ($table:literal) => {
        concat!(
    "(SELECT hour, threadId, authorId, authorUUID, posts, counts, mistakes, comments FROM ",
    $table,
    " FINAL ",
    "WHERE hour < (SELECT toStartOfHour(toDateTime(intDiv(max(v), 1000), 'America/New_York')) FROM count_hour) ",
    "UNION ALL SELECT toStartOfHour(toDateTime(intDiv(tsUs, 1000000), 'America/New_York')) AS hour, threadId, authorId, ",
    "authorUUID, toUInt32(1) AS posts, toUInt32(bitAnd(flags, 5) = 5) AS counts, toUInt32(bitAnd(flags, 5) = 1) AS mistakes, ",
    "toUInt32(bitAnd(flags, 16) != 0) AS comments FROM post WHERE bitAnd(flags, 64) = 0 ",
    "AND tsUs >= toUInt64(toUnixTimestamp((SELECT toStartOfHour(toDateTime(intDiv(max(v), 1000), 'America/New_York')) FROM count_hour))) * 1000000)"
)
    };
}

pub const LIVE_HOURS: &str = live_hours!("count_hour");
pub const MY_HOURS: &str = live_hours!("count_hour_author");
const ZONE_HOUR: &str = "toStartOfHour(toDateTime(intDiv({{}:UInt64}, 1000000), 'America/New_York'))";

fn rollup_measure(m: Measure) -> Option<&'static str> {
    Some(match m {
        Measure::Posts => "sum(posts)",
        Measure::Counts => "sum(counts)",
        Measure::Mistakes => "sum(mistakes)",
        Measure::Comments => "sum(comments)",
        Measure::Counters => "uniqExact(authorId)",
        _ => return None,
    })
}

pub fn milestone_column(q: &Query) -> Option<&'static str> {
    if q.min.is_some() || q.max.is_some() || !q.dims.iter().all(|d| d.rollup_sql().is_some()) {
        return None;
    }
    match (q.measure, &q.pattern) {
        (Measure::Counts, Some(Pattern::Get)) => Some("gets"),
        (Measure::Counts, Some(Pattern::Assist)) => Some("assists"),
        (Measure::Counts, Some(Pattern::Palindrome)) => Some("palindromes"),
        (Measure::Counts, Some(Pattern::Repdigit)) => Some("repdigits"),
        (Measure::Seconds, None) if q.authors.len() != 1 || q.dims.iter().any(|d| d.is_entity()) => Some("seconds"),
        _ => None,
    }
}

pub const MILESTONE_CUTOFF: &str =
    "(SELECT toStartOfHour(toDateTime(intDiv(max(v), 1000), 'America/New_York')) FROM milestone_hour)";

fn tail_milestones(column: &str, milestones: &[Milestone]) -> String {
    use post_codec::milestone::{lands_on_get, milestone_number, palindrome, repdigit, valid_count};
    let lands = |ahead: i64| {
        let shapes: Vec<String> = milestones
            .iter()
            .filter(|m| m.get_size > 0)
            .map(|m| {
                format!(
                    "(threadId = {} AND {})",
                    m.thread,
                    lands_on_get(&milestone_number(m.reset), ahead, m.get_size, m.offset)
                )
            })
            .collect();
        if shapes.is_empty() {
            "0".to_owned()
        } else {
            format!("({})", shapes.join(" OR "))
        }
    };
    let valid = valid_count();
    match column {
        "gets" => format!("countIf({valid} AND {})", lands(0)),
        "assists" => format!("countIf({valid} AND {})", lands(1)),
        "palindromes" => format!("countIf({valid} AND {})", palindrome()),
        "repdigits" => format!("countIf({valid} AND {})", repdigit()),
        _ => "uniqExact(intDiv(tsUs, 1000000))".to_owned(),
    }
}

fn live_milestones(column: &str, milestones: &[Milestone]) -> String {
    format!(
        "(SELECT hour, threadId, authorId, authorUUID, {column} FROM milestone_hour FINAL WHERE hour < {MILESTONE_CUTOFF}          UNION ALL SELECT toStartOfHour(toDateTime(intDiv(tsUs, 1000000), 'America/New_York')) AS hour, threadId, authorId,          any(authorUUID) AS authorUUID, toUInt32({}) AS {column} FROM post WHERE bitAnd(flags, {}) = 0          AND tsUs >= toUInt64(toUnixTimestamp({MILESTONE_CUTOFF})) * 1000000 GROUP BY hour, threadId, authorId)",
        tail_milestones(column, milestones),
        Flag::Deleted.bit(),
    )
}

pub fn live_milestone_table(columns: &[&str], milestones: &[Milestone]) -> String {
    let rolled = columns.join(", ");
    let tail: Vec<String> = columns
        .iter()
        .map(|c| format!("toUInt32({}) AS {c}", tail_milestones(c, milestones)))
        .collect();
    format!(
        "(SELECT hour, threadId, authorId, authorUUID, {rolled} FROM milestone_hour FINAL WHERE hour < {MILESTONE_CUTOFF}          UNION ALL SELECT toStartOfHour(toDateTime(intDiv(tsUs, 1000000), 'America/New_York')) AS hour, threadId, authorId,          any(authorUUID) AS authorUUID, {} FROM post WHERE bitAnd(flags, {}) = 0          AND tsUs >= toUInt64(toUnixTimestamp({MILESTONE_CUTOFF})) * 1000000 GROUP BY hour, threadId, authorId)",
        tail.join(", "),
        Flag::Deleted.bit(),
    )
}

pub fn snapped_milestone_table(columns: &[&str], milestones: &[Milestone]) -> String {
    let live = live_milestone_table(columns, milestones);
    let cols = columns.join(", ");
    format!(
        "(SELECT toDateTime(month, 'America/New_York') AS hour, threadId, authorUUID, {cols} FROM snap_milestone          UNION ALL SELECT hour, threadId, authorUUID, {cols} FROM {live}          WHERE hour >= (SELECT any(upto) FROM snap_milestone))"
    )
}

pub fn uses_rollup(q: &Query) -> bool {
    rollup_measure(q.measure).is_some()
        && q.min.is_none()
        && q.max.is_none()
        && q.pattern.is_none()
        && q.dims.iter().all(|d| d.rollup_sql().is_some())
}

fn rollup_sql(q: &Query, top_only: bool, source: &str, value: &str) -> (String, Params) {
    let mut conds = vec!["threadId IN {threads:Array(UInt16)}".to_owned()];
    let mut params: Params = vec![("param_threads", number_array(&q.threads))];
    if !q.authors.is_empty() {
        conds.push("authorUUID IN {authors:Array(String)}".into());
        params.push(("param_authors", string_array(&q.authors)));
    }
    if !q.excluded.is_empty() {
        conds.push("authorUUID NOT IN {excluded:Array(String)}".into());
        params.push(("param_excluded", string_array(&q.excluded)));
    }
    if let Some(f) = q.from_us {
        conds.push(format!("hour >= {}", ZONE_HOUR.replace("{}", "from")));
        params.push(("param_from", f.to_string()));
    }
    if let Some(t) = q.to_us {
        conds.push(format!("hour < {}", ZONE_HOUR.replace("{}", "to")));
        params.push(("param_to", t.to_string()));
    }
    let mut where_sql = conds.join(" AND ");
    if let Some(entity) = split_series(q).filter(|_| top_only) {
        let k = entity.rollup_sql().unwrap_or_default();
        where_sql = format!(
            "{where_sql} AND {k} IN (SELECT {k} FROM {source} WHERE {where_sql} GROUP BY {k} ORDER BY {value} DESC LIMIT {{series:UInt32}})"
        );
        params.push(("param_series", q.series.clamp(1, MAX_SERIES).to_string()));
    }
    let keys: Vec<String> = q
        .dims
        .iter()
        .enumerate()
        .map(|(i, d)| format!("{} AS k{}", d.rollup_sql().unwrap_or_default(), i + 1))
        .collect();
    let select = [keys, vec![format!("{value} AS v")]].concat().join(", ");
    let (group, order) = if q.dims.is_empty() {
        (String::new(), String::new())
    } else {
        let ks = (1..=q.dims.len())
            .map(|i| format!("k{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!(" GROUP BY {ks} HAVING v > 0"),
            format!(" ORDER BY {}", q.sort.sql(q.dims.len())),
        )
    };
    (
        format!(
            "SELECT {select} FROM {source} WHERE {where_sql}{group}{order} LIMIT {} FORMAT TSV",
            row_limit(q) + 1
        ),
        params,
    )
}

pub fn sql(q: &Query) -> (String, Params) {
    grouped_sql(q, true)
}

fn grouped_sql(q: &Query, top_only: bool) -> (String, Params) {
    if q.measure == Measure::Together {
        return partner_sql(q, top_only);
    }
    if uses_rollup(q) {
        let value = rollup_measure(q.measure).unwrap_or("sum(posts)");
        return rollup_sql(q, top_only, LIVE_HOURS, value);
    }
    if let Some(column) = milestone_column(q) {
        let value = if column == "seconds" {
            "sum(seconds) * 1000".to_owned()
        } else {
            format!("sum({column})")
        };
        return rollup_sql(q, top_only, &live_milestones(column, &q.milestones), &value);
    }
    if q.measure == Measure::Seconds && q.dims.is_empty() {
        let (where_sql, params) = where_clause(q);
        let source = post_source(q);
        return (
            format!(
                "SELECT sum(c) AS v FROM (SELECT intDiv(tsUs, 86400000000) AS dd, uniqExact(intDiv(tsUs, 1000000)) * 1000 AS c                  FROM {source} WHERE {where_sql} GROUP BY dd) FORMAT TSV"
            ),
            params,
        );
    }
    let (mut where_sql, mut params) = where_clause(q);
    let source = post_source(q);
    if let Some(entity) = split_series(q).filter(|_| top_only) {
        where_sql = format!(
            "{where_sql} AND {key} IN (SELECT {key} FROM {source} WHERE {where_sql} GROUP BY {key} ORDER BY {m} DESC LIMIT {{series:UInt32}})",
            key = entity.sql(),
            m = q.measure.sql(),
        );
        params.push(("param_series", q.series.clamp(1, MAX_SERIES).to_string()));
    }
    (assemble(q, &source, &where_sql, |d| d.sql()), params)
}

const ENDING_SHARE: f64 = 0.9;
const ENDING_MAX_CHARS: u32 = 16;

struct PlaceScan {
    key: String,
    from: String,
}

fn place_scan(q: &Query) -> Option<PlaceScan> {
    let [thread] = q.threads.as_slice() else {
        return None;
    };
    let dim = q.dims.iter().find(|d| d.is_place())?;
    let place = q.places.iter().find(|p| p.thread == *thread)?;
    let size = if *dim == Dim::GetPlace { place.get } else { place.split };
    if size <= 0 {
        return None;
    }
    let offset = place.offset;
    Some(PlaceScan {
        key: format!("toString(((validCountNumber - {offset} - 1) % {size}) + 1)"),
        from: format!(
            "post WHERE threadId = {thread} AND bitAnd(flags, {deleted}) = 0 AND {valid} AND validCountNumber > {offset}",
            deleted = Flag::Deleted.bit(),
            valid = post_codec::milestone::valid_count(),
        ),
    })
}

pub fn place_endings_sql(q: &Query) -> Option<String> {
    let scan = place_scan(q)?;
    Some(format!(
        "SELECT {key} AS k, right(argMax({typed}, validCountNumber), {ENDING_MAX_CHARS}) FROM {from} GROUP BY k FORMAT JSONCompactEachRow",
        key = scan.key,
        from = scan.from,
        typed = post_codec::milestone::shown_count(),
    ))
}

fn ending_coverage_sql(scan: &PlaceScan) -> String {
    format!(
        "SELECT k, count(), sumForEach(arrayMap(i -> toUInt64(endsWith(t, right(c, i))), range(1, length(c) + 1))) FROM (          SELECT {key} AS k, {typed} AS t, transform(k, {{keys:Array(String)}}, {{candidates:Array(String)}}, '') AS c          FROM {from} AND has({{keys:Array(String)}}, {key})) GROUP BY k FORMAT JSONCompactEachRow",
        key = scan.key,
        from = scan.from,
        typed = post_codec::milestone::shown_count(),
    )
}

const SEPARATORS: [char; 3] = [' ', ',', '_'];

pub fn widely_shared(candidate: &str, total: u64, ends_with: &[u64]) -> Option<String> {
    let needed = (total as f64 * ENDING_SHARE).ceil() as u64;
    let len = ends_with.iter().rposition(|n| *n >= needed)? + 1;
    let chars: Vec<char> = candidate.chars().collect();
    let start = chars.len().checked_sub(len)?;
    let mut label: String = chars[start..].iter().collect();
    let cut_mid_word = (start == 0 || chars[start - 1].is_alphanumeric()) && chars[start].is_alphanumeric();
    if cut_mid_word && let Some(space) = label.find(' ') {
        label = label[space..].to_owned();
    }
    let label = label.trim_start_matches(SEPARATORS);
    (!label.is_empty()).then(|| label.to_owned())
}

pub async fn place_endings(http: &reqwest::Client, cfg: &PostSearch, q: &Query) -> Result<Vec<(String, String)>> {
    let (Some(scan), Some(sql)) = (place_scan(q), place_endings_sql(q)) else {
        return Ok(Vec::new());
    };
    let candidates: Vec<(String, String)> = run(http, cfg, sql, &Vec::new())
        .await?
        .lines()
        .filter_map(|line| {
            let (key, latest): (String, String) = serde_json::from_str(line).ok()?;
            (!latest.is_empty()).then_some((key, latest))
        })
        .collect();
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let (keys, values): (Vec<String>, Vec<String>) = candidates.iter().cloned().unzip();
    let params: Params = vec![
        ("param_keys", string_array(&keys)),
        ("param_candidates", string_array(&values)),
    ];
    let body = run(http, cfg, ending_coverage_sql(&scan), &params).await?;
    Ok(body
        .lines()
        .filter_map(|line| {
            let (key, total, ends_with): (String, u64, Vec<u64>) = serde_json::from_str(line).ok()?;
            let candidate = &candidates.iter().find(|(k, _)| *k == key)?.1;
            Some((key, widely_shared(candidate, total, &ends_with)?))
        })
        .collect())
}

pub fn has_totals(q: &Query) -> bool {
    !q.dims.is_empty()
        && q.measure != Measure::RollTime
        && q.measure != Measure::Seconds
        && q.measure != Measure::Counters
        && !(q.measure == Measure::Together && q.dims.iter().any(|d| d.is_person()) && q.author_ids.len() != 1)
        && !q.measure.reads_replies()
}

pub fn axis_index(q: &Query) -> Option<usize> {
    split_series(q).and_then(|_| q.dims.iter().position(|d| !d.is_entity()))
}

pub fn totals_sql(q: &Query) -> Option<(String, Params)> {
    if !has_totals(q) {
        return None;
    }
    let (full, params) = grouped_sql(q, false);
    let inner = &full[..full.rfind(" ORDER BY ")?];
    let sql = match axis_index(q) {
        Some(i) => {
            let k = format!("k{}", i + 1);
            format!("SELECT {k}, sum(v) FROM ({inner}) GROUP BY {k} FORMAT TSV")
        }
        None => format!("SELECT sum(v) FROM ({inner}) FORMAT TSV"),
    };
    Some((sql, params))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Totals {
    pub all: Option<u64>,
    pub by_axis: Vec<Row>,
}

pub async fn totals(http: &reqwest::Client, cfg: &PostSearch, q: &Query) -> Result<Totals> {
    let Some((sql, params)) = totals_sql(q) else {
        return Ok(Totals::default());
    };
    let body = run(http, cfg, sql, &params).await?;
    Ok(match axis_index(q) {
        Some(_) => Totals {
            all: None,
            by_axis: parse_rows(&body, 1)?,
        },
        None => Totals {
            all: Some(body.trim().parse().unwrap_or(0)),
            by_axis: Vec::new(),
        },
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub keys: Vec<String>,
    pub value: u64,
}

pub fn parse_rows(body: &str, dims: usize) -> Result<Vec<Row>> {
    body.lines()
        .filter(|l| !l.is_empty())
        .map(|line| {
            let mut cells: Vec<&str> = line.split('\t').collect();
            if cells.len() != dims + 1 {
                bail!("clickhouse row {line:?}");
            }
            let value = cells
                .pop()
                .unwrap_or_default()
                .parse()
                .with_context(|| format!("value in {line:?}"))?;
            Ok(Row {
                keys: cells.into_iter().map(str::to_owned).collect(),
                value,
            })
        })
        .collect()
}

pub struct Outcome {
    pub rows: Vec<Row>,
    pub truncated: bool,
}

struct GroupEnd {
    key: String,
    last_id: u64,
    number: i64,
    ts_us: u64,
}

fn roll_ends_sql(q: &Query) -> (String, Params) {
    let (where_sql, params) = where_clause(q);
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    let key = q.dims.first().map_or_else(|| "0".to_owned(), |d| d.sql());
    let sql = format!(
        "SELECT {} AS k, max(id) AS last, argMax(validCountNumber, id), argMax(tsUs, id) FROM post \
         WHERE {where_sql} AND bitAnd(flags, {valid}) = {valid} GROUP BY k ORDER BY k LIMIT {} FORMAT TSV",
        key,
        row_limit(q) + 1
    );
    (sql, params)
}

fn roll_starts_sql(thread: i64, targets: &[i64]) -> (String, Params) {
    let valid = Flag::IsCount.bit() | Flag::Valid.bit();
    (
        format!(
            "SELECT validCountNumber, id, tsUs FROM post WHERE threadId = {{t:UInt16}} \
             AND bitAnd(flags, {valid}) = {valid} AND bitAnd(flags, {}) = 0 \
             AND validCountNumber IN {{targets:Array(Int64)}} FORMAT TSV",
            Flag::Deleted.bit()
        ),
        vec![
            ("param_t", thread.to_string()),
            ("param_targets", number_array(targets)),
        ],
    )
}

pub fn roll_value(end: (u64, u64), starts: &[(i64, u64, u64)], target: i64) -> Option<u64> {
    let (end_id, end_ts) = end;
    starts
        .iter()
        .filter(|(n, id, _)| *n == target && *id < end_id)
        .max_by_key(|(_, id, _)| *id)
        .map(|(_, _, ts)| end_ts.saturating_sub(*ts) / 1000)
}

async fn execute_roll(http: &reqwest::Client, cfg: &PostSearch, q: &Query) -> Result<Outcome> {
    let (sql, params) = roll_ends_sql(q);
    let body = run(http, cfg, sql, &params).await?;
    let mut ends: Vec<GroupEnd> = Vec::new();
    for line in body.lines().filter(|l| !l.is_empty()) {
        let c: Vec<&str> = line.split('\t').collect();
        if c.len() != 4 {
            bail!("clickhouse row {line:?}");
        }
        ends.push(GroupEnd {
            key: c[0].to_owned(),
            last_id: c[1].parse()?,
            number: c[2].parse()?,
            ts_us: c[3].parse()?,
        });
    }
    let limit = row_limit(q) as usize;
    let truncated = ends.len() > limit;
    ends.truncate(limit);
    let mut targets: Vec<i64> = ends.iter().map(|e| e.number - q.roll).filter(|n| *n >= 0).collect();
    targets.sort_unstable();
    targets.dedup();
    let thread = q.threads.first().copied().unwrap_or_default();
    let (sql, params) = roll_starts_sql(thread, &targets);
    let starts: Vec<(i64, u64, u64)> = run(http, cfg, sql, &params)
        .await?
        .lines()
        .filter_map(|l| {
            let mut c = l.split('\t');
            Some((
                c.next()?.parse().ok()?,
                c.next()?.parse().ok()?,
                c.next()?.parse().ok()?,
            ))
        })
        .collect();
    let mut rows: Vec<Row> = ends
        .into_iter()
        .filter_map(|e| {
            let value = roll_value((e.last_id, e.ts_us), &starts, e.number - q.roll)?;
            Some(Row {
                keys: if q.dims.is_empty() { Vec::new() } else { vec![e.key] },
                value,
            })
        })
        .collect();
    sort_rows(&mut rows, q.sort);
    Ok(Outcome { rows, truncated })
}

fn sort_rows(rows: &mut [Row], sort: Sort) {
    match sort {
        Sort::ValueDesc => rows.sort_by(|a, b| b.value.cmp(&a.value).then_with(|| a.keys.cmp(&b.keys))),
        Sort::ValueAsc => rows.sort_by(|a, b| a.value.cmp(&b.value).then_with(|| a.keys.cmp(&b.keys))),
        Sort::KeyAsc => {}
        Sort::KeyDesc => rows.reverse(),
    }
}

pub async fn execute(http: &reqwest::Client, cfg: &PostSearch, q: &Query) -> Result<Outcome> {
    if q.measure == Measure::RollTime {
        return execute_roll(http, cfg, q).await;
    }
    let (sql, params) = sql(q);
    let mut rows = parse_rows(&run(http, cfg, sql, &params).await?, q.dims.len())?;
    let limit = row_limit(q) as usize;
    let truncated = rows.len() > limit;
    rows.truncate(limit);
    Ok(Outcome { rows, truncated })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(measure: Measure, dims: Vec<Dim>) -> Query {
        Query {
            measure,
            dims,
            threads: vec![1, 2],
            authors: vec![],
            excluded: vec![],
            from_us: None,
            to_us: None,
            min: None,
            max: None,
            pattern: None,
            sort: Sort::ValueDesc,
            limit: DEFAULT_LIMIT,
            series: DEFAULT_SERIES,
            range: DEFAULT_RANGE,
            author_ids: vec![],
            excluded_ids: vec![],
            roll: DEFAULT_ROLL,
            milestones: vec![],
            places: vec![],
        }
    }

    fn param<'a>(params: &'a Params, key: &str) -> Option<&'a str> {
        params.iter().find(|(k, _)| *k == key).map(|(_, v)| v.as_str())
    }

    #[test]
    fn private_columns_never_appear() {
        let dims = [
            Dim::Counter,
            Dim::Thread,
            Dim::Year,
            Dim::Month,
            Dim::Week,
            Dim::Day,
            Dim::Hour,
            Dim::HourOfDay,
            Dim::Weekday,
            Dim::SplitPlace,
            Dim::GetPlace,
            Dim::Range,
        ];
        let measures = [
            Measure::Posts,
            Measure::Counts,
            Measure::Mistakes,
            Measure::Comments,
            Measure::Counters,
        ];
        for m in measures {
            for d in dims {
                let mut q = query(m, vec![d]);
                q.pattern = Some(Pattern::Repdigit);
                q.authors = vec!["a".into()];
                q.excluded = vec!["b".into()];
                assert!(!sql(&q).0.contains("phy"), "{m:?} {d:?}");
            }
        }
    }

    #[test]
    fn counts_and_mistakes_match_the_stats_service() {
        let both = Flag::IsCount.bit() | Flag::Valid.bit();
        assert_eq!(
            Measure::Counts.sql(),
            format!("countIf(bitAnd(flags, {both}) = {both})")
        );
        assert_eq!(
            Measure::Mistakes.sql(),
            format!("countIf(bitAnd(flags, {both}) = {})", Flag::IsCount.bit())
        );
    }

    #[test]
    fn deleted_posts_and_excluded_counters_are_left_out() {
        let mut q = query(Measure::Counts, vec![Dim::Counter]);
        q.excluded = vec!["banned-1".into()];
        q.pattern = Some(Pattern::Palindrome);
        let (s, params) = sql(&q);
        assert!(s.contains(&format!("bitAnd(flags, {}) = 0", Flag::Deleted.bit())));
        assert!(s.contains("authorUUID NOT IN {excluded:Array(String)}"));
        assert_eq!(param(&params, "param_excluded"), Some("['banned-1']"));
    }

    #[test]
    fn user_values_are_bound_parameters() {
        let mut q = query(Measure::Counts, vec![Dim::Counter]);
        q.authors = vec!["x'); DROP TABLE post; --".into()];
        q.pattern = Some(Pattern::EndsWith("69".into()));
        let (s, params) = sql(&q);
        assert!(!s.contains("DROP") && !s.contains("'69'"));
        assert_eq!(param(&params, "param_suffix"), Some("69"));
    }

    #[test]
    fn patterns_validate_their_argument() {
        assert_eq!(
            Pattern::parse(Some("endsWith"), Some(" 420 ")),
            Some(Pattern::EndsWith("420".into()))
        );
        assert_eq!(Pattern::parse(Some("endsWith"), Some("4a")), None);
        assert_eq!(Pattern::parse(Some("multipleOf"), Some("1")), None);
        assert_eq!(
            Pattern::parse(Some("multipleOf"), Some("1000")),
            Some(Pattern::MultipleOf(1000))
        );
        assert_eq!(Pattern::parse(Some("nonsense"), None), None);
    }

    #[test]
    fn measure_names_round_trip() {
        for m in [
            Measure::Posts,
            Measure::Counts,
            Measure::Mistakes,
            Measure::Comments,
            Measure::Counters,
            Measure::Together,
            Measure::RollTime,
            Measure::Seconds,
        ] {
            assert_eq!(Measure::parse(Some(m.name())), m);
        }
    }

    #[test]
    fn time_posting_counts_distinct_seconds_from_posts() {
        let mut q = query(Measure::Seconds, vec![Dim::Month]);
        assert_eq!(validate(&q), Ok(()));
        assert!(sql(&q).0.contains("sum(seconds) * 1000 AS v") && sql(&q).0.contains("FROM milestone_hour FINAL"));
        q.authors = vec!["a".into()];
        assert_eq!(validate(&q), Ok(()));
        let (s, _) = sql(&q);
        assert!(
            !uses_rollup(&q) && s.contains("uniqExact(intDiv(tsUs, 1000000)) * 1000 AS v") && s.contains("FROM post")
        );
        q.dims = vec![];
        assert!(sql(&q).0.contains("GROUP BY dd"));
        q.dims = vec![Dim::Counter];
        assert_eq!(validate(&q), Ok(()));
        assert_eq!(milestone_column(&q), Some("seconds"));
        q.dims = vec![Dim::SplitPlace];
        assert_eq!(validate(&q), Err(Invalid::SecondsShape));
    }

    #[test]
    fn simple_shapes_read_the_hourly_rollup() {
        let mut q = query(Measure::Counts, vec![Dim::Month, Dim::Counter]);
        q.from_us = Some(1);
        q.excluded = vec!["b".into()];
        let (s, params) = sql(&q);
        assert!(s.contains(&format!("FROM {LIVE_HOURS} WHERE")));
        assert!(s.contains("sum(counts) AS v") && s.contains("toStartOfMonth(hour) AS k1"));
        assert!(s.contains("hour >= toStartOfHour(toDateTime(intDiv({from:UInt64}"));
        assert!(s.contains("authorUUID NOT IN {excluded:Array(String)}"));
        assert_eq!(param(&params, "param_series"), Some("8"));
        let mut numbered = query(Measure::Counts, vec![Dim::Counter]);
        numbered.pattern = Some(Pattern::Palindrome);
        assert!(!uses_rollup(&numbered) && sql(&numbered).0.contains("FROM post"));
        assert!(!uses_rollup(&query(Measure::Counts, vec![Dim::SplitPlace])));
        assert!(!uses_rollup(&query(Measure::Together, vec![Dim::Pair])));
    }

    #[test]
    fn rolling_time_needs_one_thread_and_one_axis() {
        let mut q = query(Measure::RollTime, vec![Dim::Month]);
        q.threads = vec![1];
        assert_eq!(validate(&q), Ok(()));
        q.dims = vec![Dim::Range];
        assert_eq!(validate(&q), Ok(()));
        q.dims = vec![Dim::Counter];
        assert_eq!(validate(&q), Err(Invalid::RollShape));
        q.dims = vec![Dim::Month, Dim::Counter];
        assert_eq!(validate(&q), Err(Invalid::RollShape));
        q.dims = vec![];
        assert_eq!(validate(&q), Ok(()));
        q.dims = vec![Dim::Month];
        q.threads = vec![1, 2];
        assert_eq!(validate(&q), Err(Invalid::RollShape));
    }

    #[test]
    fn rolling_time_uses_the_latest_earlier_count_with_that_number() {
        let starts = [(900, 10, 1_000_000), (900, 50, 4_000_000), (900, 99, 9_000_000)];
        assert_eq!(roll_value((60, 10_000_000), &starts, 900), Some(6_000));
        assert_eq!(roll_value((60, 10_000_000), &starts, 800), None);
        assert_eq!(roll_value((5, 10_000_000), &starts, 900), None);
    }

    #[test]
    fn rolling_ends_are_valid_counts_grouped_by_the_axis() {
        let mut q = query(Measure::RollTime, vec![Dim::Range]);
        q.threads = vec![3];
        let (s, params) = roll_ends_sql(&q);
        assert!(
            s.contains("max(id) AS last") && s.contains("argMax(tsUs, id)") && s.contains("intDiv(validCountNumber")
        );
        assert_eq!(param(&params, "param_range"), Some("1000"));
    }

    #[test]
    fn together_reads_the_partner_summary() {
        let mut q = query(Measure::Together, vec![Dim::Counter, Dim::Partner]);
        q.author_ids = vec![80];
        q.excluded_ids = vec![9];
        q.from_us = Some(1);
        let (s, params) = sql(&q);
        assert!(s.contains("FROM partner_day FINAL") && s.contains("UNION ALL") && !s.contains("FROM post"));
        assert!(s.contains("me IN {aids:Array(UInt32)}") && s.contains("other NOT IN {xids:Array(UInt32)}"));
        assert!(s.contains("day >= toDate(toDateTime(intDiv({from:UInt64}"));
        assert_eq!(param(&params, "param_aids"), Some("[80]"));
        let pairs = sql(&query(Measure::Together, vec![Dim::Pair])).0;
        assert!(!pairs.contains("UNION ALL") && pairs.contains("least(me, other)"));
    }

    #[test]
    fn partner_shapes_are_validated() {
        assert_eq!(
            validate(&query(Measure::Together, vec![Dim::Month, Dim::Partner])),
            Ok(())
        );
        assert_eq!(
            validate(&query(Measure::Counts, vec![Dim::Partner])),
            Err(Invalid::PartnerShape)
        );
        assert_eq!(
            validate(&query(Measure::Together, vec![Dim::HourOfDay])),
            Err(Invalid::PartnerShape)
        );
        assert_eq!(
            validate(&query(Measure::Together, vec![Dim::Pair, Dim::Counter])),
            Err(Invalid::PartnerShape)
        );
        let mut numbered = query(Measure::Together, vec![Dim::Counter]);
        numbered.pattern = Some(Pattern::Palindrome);
        assert_eq!(validate(&numbered), Err(Invalid::PartnerShape));
    }

    #[test]
    fn straights_run_up_or_down_without_leading_zeros() {
        let all = straights();
        assert!(
            all.contains(&123) && all.contains(&9876) && all.contains(&123_456_789) && all.contains(&9_876_543_210)
        );
        assert!(all.contains(&210) && !all.contains(&12) && !all.contains(&135) && !all.contains(&12_345_678_901));
        assert!(all.iter().all(|n| *n >= 100));
    }

    #[test]
    fn number_dims_restrict_to_valid_counts_and_bind_the_range() {
        let mut q = query(Measure::Posts, vec![Dim::Range]);
        q.range = 10_000;
        let (s, params) = sql(&q);
        let both = Flag::IsCount.bit() | Flag::Valid.bit();
        assert!(s.contains(&format!("bitAnd(flags, {both}) = {both}")));
        assert!(s.contains("intDiv(validCountNumber, {range:Int64})"));
        assert_eq!(param(&params, "param_range"), Some("10000"));
        assert!(param(&sql(&query(Measure::Posts, vec![Dim::SplitPlace])).1, "param_range").is_none());
    }

    #[test]
    fn contains_binds_its_digits() {
        let mut q = query(Measure::Counts, vec![]);
        q.pattern = Pattern::parse(Some("contains"), Some("420"));
        let (s, params) = sql(&q);
        assert!(s.contains("position(toString(validCountNumber), {digits:String}) > 0"));
        assert_eq!(param(&params, "param_digits"), Some("420"));
        assert_eq!(Pattern::parse(Some("contains"), Some("")), None);
    }

    #[test]
    fn totals_only_for_measures_that_add_up() {
        assert!(has_totals(&query(Measure::Counts, vec![Dim::Counter])));
        assert!(!has_totals(&query(Measure::Counters, vec![Dim::Thread])));
        assert!(!has_totals(&query(Measure::Together, vec![Dim::Counter])));
        assert!(has_totals(&query(Measure::Together, vec![Dim::Pair])));
        let mut one = query(Measure::Together, vec![Dim::Partner]);
        one.author_ids = vec![7];
        assert!(has_totals(&one));
    }

    #[test]
    fn raw_rows_without_any_counts_are_left_out() {
        let mut q = query(Measure::Comments, vec![Dim::Counter]);
        q.min = Some(1);
        assert!(sql(&q).0.contains("HAVING v > 0"));
        let mut rate = query(Measure::MistakeRate, vec![Dim::Counter]);
        rate.min = Some(1);
        assert!(!sql(&rate).0.contains("HAVING v > 0"));
    }

    #[test]
    fn number_filters_restrict_to_valid_counts() {
        let mut q = query(Measure::Posts, vec![]);
        assert!(!sql(&q).0.contains("validCountNumber"));
        q.min = Some(1000);
        let (s, _) = sql(&q);
        let both = Flag::IsCount.bit() | Flag::Valid.bit();
        assert!(
            s.contains(&format!("bitAnd(flags, {both}) = {both}")) && s.contains("validCountNumber >= {min:Int64}")
        );
    }

    #[test]
    fn gets_read_displayed_numbers_only_in_reset_threads() {
        let mut q = query(Measure::Counts, vec![Dim::Counter]);
        q.pattern = Some(Pattern::Assist);
        assert_eq!(milestone_column(&q), Some("assists"));
        assert!(sql(&q).0.contains("sum(assists) AS v"));
        q.min = Some(1);
        q.milestones = vec![
            Milestone {
                thread: 1,
                get_size: 1000,
                offset: 0,
                reset: false,
            },
            Milestone {
                thread: 2,
                get_size: 100,
                offset: 50,
                reset: true,
            },
        ];
        let (s, _) = sql(&q);
        assert!(!uses_rollup(&q));
        assert!(s.contains("FROM post WHERE threadId IN (1) AND (validCountNumber + 1) % 1000 = 0 UNION ALL"));
        assert!(s.contains("FROM post WHERE threadId IN (2) AND (toInt64OrNull("));
        assert!(s.contains("'[,_ ]', '')) + 1) > 50 AND"));
    }

    #[test]
    fn live_hours_count_like_the_rollup() {
        let valid_count = Flag::IsCount.bit() | Flag::Valid.bit();
        assert!(LIVE_HOURS.contains(&format!("bitAnd(flags, {valid_count}) = {valid_count}) AS counts")));
        assert!(LIVE_HOURS.contains(&format!(
            "bitAnd(flags, {valid_count}) = {}) AS mistakes",
            Flag::IsCount.bit()
        )));
        assert!(LIVE_HOURS.contains(&format!("bitAnd(flags, {}) != 0) AS comments", Flag::HasComment.bit())));
        assert!(LIVE_HOURS.contains(&format!("FROM post WHERE bitAnd(flags, {}) = 0", Flag::Deleted.bit())));
    }

    #[test]
    fn time_by_entity_keeps_only_the_top_series() {
        let q = query(Measure::Counts, vec![Dim::Month, Dim::Counter]);
        let (s, params) = sql(&q);
        assert!(s.contains(&format!("authorUUID IN (SELECT authorUUID FROM {LIVE_HOURS} WHERE")));
        assert_eq!(param(&params, "param_series"), Some("8"));
        assert_eq!(row_limit(&q), 8 * MAX_POINTS_PER_SERIES);
        let mut many = q.clone();
        many.series = 20;
        assert_eq!(row_limit(&many), 20 * MAX_POINTS_PER_SERIES);
        let pairs = query(Measure::Counts, vec![Dim::Counter, Dim::Thread]);
        assert!(!sql(&pairs).0.contains("{series:UInt32}"));
        assert_eq!(row_limit(&pairs), DEFAULT_LIMIT);
    }

    #[test]
    fn shapes_are_validated() {
        assert_eq!(
            validate(&query(Measure::Counters, vec![Dim::Counter])),
            Err(Invalid::CountersByCounter)
        );
        assert_eq!(
            validate(&query(Measure::Counts, vec![Dim::Day, Dim::Day])),
            Err(Invalid::RepeatedDim)
        );
        assert_eq!(
            validate(&query(Measure::Counts, vec![Dim::Day, Dim::Counter, Dim::Thread])),
            Err(Invalid::TooManyDims)
        );
        assert_eq!(validate(&query(Measure::Counters, vec![Dim::Month])), Ok(()));
        assert_eq!(
            validate(&query(Measure::Mistakes, vec![Dim::Range])),
            Err(Invalid::MistakesByNumber)
        );
        assert_eq!(validate(&query(Measure::Mistakes, vec![Dim::GetPlace])), Ok(()));
        assert_eq!(
            validate(&query(Measure::RollTime, vec![Dim::SplitPlace])),
            Err(Invalid::RollShape)
        );
    }

    #[test]
    fn endings_need_ninety_percent_of_posts() {
        assert_eq!(widely_shared("001", 100, &[100, 95, 95]), Some("001".into()));
        assert_eq!(widely_shared("3001", 100, &[100, 99, 99, 10]), Some("001".into()));
        assert_eq!(widely_shared("L1", 100, &[11, 1]), None);
        assert_eq!(
            widely_shared("sand one", 100, &[100, 100, 100, 100, 95, 95, 95, 95]),
            Some("one".into())
        );
        assert_eq!(
            widely_shared("052,050", 100, &[100, 100, 100, 100, 5, 1, 1]),
            Some("050".into())
        );
        let mut q = query(Measure::Counts, vec![Dim::SplitPlace]);
        q.threads = vec![3];
        q.places = vec![Place {
            thread: 3,
            split: 100,
            get: 1000,
            offset: 0,
        }];
        assert!(place_endings_sql(&q).is_some_and(|s| s.contains("% 100) + 1")));
        q.threads = vec![3, 4];
        assert!(place_endings_sql(&q).is_none());
    }

    #[test]
    fn places_and_reply_measures_read_the_reply_table() {
        let mut q = query(Measure::ReplyTime, vec![Dim::SplitPlace, Dim::Counter]);
        q.places = vec![Place {
            thread: 1,
            split: 1000,
            get: 10_000,
            offset: 0,
        }];
        let (s, params) = sql(&q);
        assert!(s.contains("FROM post_reply WHERE") && s.contains("quantileBFloat16If(0.5)(gapMs"));
        assert!(s.contains("has({place_threads:Array(UInt16)}, threadId)"));
        assert_eq!(param(&params, "param_split_sizes"), Some("[1000]"));
        assert!(!has_totals(&q));
        let mut gets = query(Measure::Counts, vec![Dim::GetPlace]);
        gets.places = q.places.clone();
        assert!(sql(&gets).0.contains("FROM post_reply") && has_totals(&gets));
        let mut get_pattern = query(Measure::MistakeRate, vec![Dim::Counter]);
        get_pattern.pattern = Some(Pattern::Get);
        assert_eq!(validate(&get_pattern), Err(Invalid::ReplyShape));
    }

    #[test]
    fn sort_defaults_follow_the_first_dimension() {
        assert_eq!(Sort::parse(None, &[Dim::Month]), Sort::KeyAsc);
        assert_eq!(Sort::parse(None, &[Dim::Counter]), Sort::ValueDesc);
        assert_eq!(Sort::ValueDesc.sql(2), "v DESC, k1, k2");
        assert_eq!(Sort::KeyAsc.sql(1), "k1 ASC");
    }

    #[test]
    fn totals_sum_every_group_not_just_the_shown_rows() {
        let mut q = query(Measure::Counts, vec![Dim::Counter]);
        q.sort = Sort::ValueAsc;
        let (s, _) = totals_sql(&q).unwrap();
        assert!(s.starts_with("SELECT sum(v) FROM (SELECT "));
        assert!(!s.contains("LIMIT") && !s.contains("ORDER BY"));
    }

    #[test]
    fn split_totals_cover_every_series_per_axis_key() {
        let q = query(Measure::Counts, vec![Dim::Month, Dim::Thread]);
        let (s, params) = totals_sql(&q).unwrap();
        assert!(s.starts_with("SELECT k1, sum(v) FROM (") && s.contains("GROUP BY k1 FORMAT TSV"));
        assert!(param(&params, "param_series").is_none());
        let mut pairs = query(Measure::Together, vec![Dim::Month, Dim::Partner]);
        pairs.author_ids = vec![7];
        assert!(totals_sql(&pairs).unwrap().0.contains("GROUP BY k1 FORMAT TSV"));
    }

    #[test]
    fn durations_and_plain_totals_have_no_share_totals() {
        assert!(totals_sql(&query(Measure::Posts, vec![])).is_none());
        assert!(totals_sql(&query(Measure::RollTime, vec![Dim::Month])).is_none());
    }

    #[test]
    fn totals_have_no_group_or_order() {
        let (s, _) = sql(&query(Measure::Posts, vec![]));
        assert!(!s.contains("GROUP BY") && !s.contains("ORDER BY"));
    }

    #[test]
    fn rows_parse_and_reject_bad_shapes() {
        assert_eq!(
            parse_rows("a\t1\t5\nb\t2\t7\n", 2).unwrap(),
            vec![
                Row {
                    keys: vec!["a".into(), "1".into()],
                    value: 5
                },
                Row {
                    keys: vec!["b".into(), "2".into()],
                    value: 7
                },
            ]
        );
        assert!(parse_rows("a\t1\n", 2).is_err());
    }
}

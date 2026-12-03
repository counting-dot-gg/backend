pub const TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS query_preset (\
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, \
    ownerUuid VARCHAR(255) NOT NULL, \
    title VARCHAR(120) NOT NULL, \
    slug VARCHAR(80) NOT NULL, \
    search VARCHAR(2000) NOT NULL, \
    bot JSON NOT NULL, \
    uses INT NOT NULL DEFAULT 0, \
    createdAt BIGINT NOT NULL, \
    updatedAt BIGINT NOT NULL, \
    deleted TINYINT NOT NULL DEFAULT 0, \
    hidden TINYINT NOT NULL DEFAULT 0, \
    KEY query_preset_owner (ownerUuid), \
    KEY query_preset_slug (slug), \
    KEY query_preset_uses (uses)\
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci";

pub const STAR_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS query_preset_star (\
    presetId INT NOT NULL, \
    counterUuid VARCHAR(255) NOT NULL, \
    createdAt BIGINT NOT NULL, \
    PRIMARY KEY (presetId, counterUuid), \
    KEY query_preset_star_counter (counterUuid)\
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci";

pub const STAR_COLUMNS: &str = "(SELECT COUNT(*) FROM query_preset_star s WHERE s.presetId = p.id) AS stars, \
    EXISTS(SELECT 1 FROM query_preset_star m WHERE m.presetId = p.id AND m.counterUuid = ?) AS starred";

pub const PUBLIC_FROM: &str = "query_preset p JOIN counters c ON c.uuid = p.ownerUuid";
pub const PUBLIC_WHERE: &str =
    "p.deleted = 0 AND p.hidden = 0 AND c.roles NOT LIKE '%banned%' AND c.roles NOT LIKE '%muted%'";

pub const SLUG_MAX: usize = 80;
pub const FALLBACK_SLUG: &str = "query";

pub fn slugify(title: &str) -> String {
    let mut out = String::new();
    for c in title.to_lowercase().chars() {
        if c == '\'' || c == '\u{2019}' {
            continue;
        }
        if c.is_ascii_alphanumeric() {
            out.push(c);
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed: String = out.trim_matches('-').chars().take(SLUG_MAX).collect();
    let trimmed = trimmed.trim_end_matches('-');
    if trimmed.is_empty() {
        FALLBACK_SLUG.to_owned()
    } else {
        trimmed.to_owned()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Alias {
    Id(i64),
    Slug(String),
}

pub fn parse_alias(raw: &str) -> Option<Alias> {
    let value = raw.trim().trim_start_matches('/').trim_start_matches("q/");
    if value.is_empty() {
        return None;
    }
    if let Ok(id) = value.parse::<i64>() {
        return (id > 0).then_some(Alias::Id(id));
    }
    if let Some((_, tail)) = value.rsplit_once('-')
        && let Ok(id) = tail.parse::<i64>()
        && id > 0
    {
        return Some(Alias::Id(id));
    }
    Some(Alias::Slug(slugify(value)))
}

pub struct Candidate {
    pub id: i64,
    pub slug: String,
    pub uses: i64,
}

fn words(slug: &str) -> Vec<&str> {
    slug.split('-').filter(|w| !w.is_empty()).collect()
}

fn edit_distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (above + 1).min(row[j] + 1).min(diagonal + usize::from(ca != *cb));
            diagonal = above;
        }
    }
    row[b.len()]
}

fn word_matches(wanted: &str, have: &str) -> bool {
    have.starts_with(wanted) || (wanted.chars().count() >= 4 && edit_distance(wanted, have) <= 1)
}

pub fn closest(wanted_slug: &str, candidates: &[Candidate]) -> Option<usize> {
    let wanted = words(wanted_slug);
    if wanted.is_empty() {
        return None;
    }
    candidates
        .iter()
        .enumerate()
        .filter_map(|(i, c)| {
            let have = words(&c.slug);
            let hits = wanted
                .iter()
                .filter(|w| have.iter().any(|h| word_matches(w, h)))
                .count();
            (hits * 2 >= wanted.len() && hits > 0).then_some((i, hits, have.len()))
        })
        .max_by(|a, b| {
            let (ca, cb) = (&candidates[a.0], &candidates[b.0]);
            a.1.cmp(&b.1)
                .then(b.2.cmp(&a.2))
                .then(ca.uses.cmp(&cb.uses))
                .then(cb.id.cmp(&ca.id))
        })
        .map(|(i, _, _)| i)
}

pub fn path(slug: &str, id: i64) -> String {
    format!("/q/{slug}-{id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugs_match_the_blog_scheme() {
        assert_eq!(slugify("Nice!! (69s) by counter"), "nice-69s-by-counter");
        assert_eq!(slugify("Who's #1?"), "whos-1");
        assert_eq!(slugify("  ---  "), "query");
        assert_eq!(slugify(&"a".repeat(200)).len(), SLUG_MAX);
    }

    #[test]
    fn aliases_resolve_by_id_or_name() {
        assert_eq!(parse_alias("42"), Some(Alias::Id(42)));
        assert_eq!(parse_alias("nice-69s-42"), Some(Alias::Id(42)));
        assert_eq!(parse_alias("/q/nice-42"), Some(Alias::Id(42)));
        assert_eq!(parse_alias("Top Counters"), Some(Alias::Slug("top-counters".into())));
        assert_eq!(parse_alias("0"), None);
        assert_eq!(parse_alias("  "), None);
    }

    fn candidates(list: &[(i64, &str, i64)]) -> Vec<Candidate> {
        list.iter()
            .map(|(id, slug, uses)| Candidate {
                id: *id,
                slug: (*slug).into(),
                uses: *uses,
            })
            .collect()
    }

    #[test]
    fn closest_prefers_more_matching_words_then_shorter_names_then_use() {
        let all = candidates(&[
            (1, "top-counters", 5),
            (2, "top-counters-this-week", 50),
            (3, "top-threads", 90),
            (4, "fastest-splits", 1),
        ]);
        assert_eq!(closest("top-counters", &all), Some(0));
        assert_eq!(closest("counters-week", &all), Some(1));
        assert_eq!(closest("top", &all), Some(2));
        assert_eq!(closest("fast", &all), Some(3));
        assert_eq!(closest("fastets-split", &all), Some(3));
        assert_eq!(closest("palindromes", &all), None);
        assert_eq!(closest("", &all), None);
    }
}

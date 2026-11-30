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
}

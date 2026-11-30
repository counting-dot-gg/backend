pub const LRWOED_TABLE_SQL: &str = "CREATE TABLE IF NOT EXISTS lrwoed_result (\
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, \
    counterUuid VARCHAR(255) NOT NULL, \
    day INT NULL, \
    guesses INT NOT NULL, \
    maxGuesses INT NOT NULL, \
    won TINYINT NOT NULL, \
    createdAt BIGINT NOT NULL, \
    KEY lrwoed_result_counter (counterUuid)\
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci";

pub const MAX_GUESSES: i64 = 20;

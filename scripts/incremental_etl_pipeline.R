# Incremental operational-data ETL pipeline


library(readxl)
library(dplyr)
library(DBI)
library(RMariaDB)
library(purrr)
library(stringr)
library(purrr)
library(lubridate)
library(hms)
library(showtext)
library(sysfonts)

get_required_env <- function(name) {
  value <- Sys.getenv(name, unset = NA_character_)
  if (is.na(value) || !nzchar(value)) {
    stop(sprintf("Missing required environment variable: %s", name), call. = FALSE)
  }
  value
}

get_bool_env <- function(name, default = FALSE) {
  value <- Sys.getenv(name, unset = if (default) "true" else "false")
  tolower(str_trim(value)) %in% c("1", "true", "yes", "on")
}

if (!get_bool_env("ENABLE_DATABASE_WRITE", default = FALSE)) {
  stop(
    paste(
      "Database writes are disabled.",
      "Review the source directories and target databases,",
      "then set ENABLE_DATABASE_WRITE=true to run this ETL pipeline."
    ),
    call. = FALSE
  )
}

connect_mariadb <- function(dbname) {
  mariadb_port <- as.integer(Sys.getenv("MARIADB_PORT", "3306"))
  if (is.na(mariadb_port)) {
    stop("MARIADB_PORT must be a valid integer", call. = FALSE)
  }

  user_env <- if (nzchar(Sys.getenv("MARIADB_WRITE_USER"))) "MARIADB_WRITE_USER" else "MARIADB_USER"
  password_env <- if (nzchar(Sys.getenv("MARIADB_WRITE_PASSWORD"))) "MARIADB_WRITE_PASSWORD" else "MARIADB_PASSWORD"

  DBI::dbConnect(
    RMariaDB::MariaDB(),
    host = Sys.getenv("MARIADB_HOST", "127.0.0.1"),
    port = mariadb_port,
    user = get_required_env(user_env),
    password = get_required_env(password_env),
    dbname = dbname
  )
}

close_mariadb <- function(con) {
  tryCatch(
    {
      if (DBI::dbIsValid(con)) {
        DBI::dbDisconnect(con)
      }
    },
    error = function(e) invisible(FALSE)
  )
}

#Warranty detail
con <- connect_mariadb(Sys.getenv("WARRANTY_DATABASE", "warranty_analytics"))

#------------------------
# Warranty Incremental ETL
#------------------------

folder_path <- get_required_env("WARRANTY_SOURCE_DIR")

key_headers <- c("申請日", "申請單號碼", "申請狀況")

create_index_safe <- function(con, sql) {
  tryCatch(
    dbExecute(con, sql),
    error = function(e) {
      if (grepl("Duplicate key name", e$message)) {
        message("Index 已存在，略過。")
      } else {
        message("Index 建立失敗：", e$message)
      }
    }
  )
}

modify_warranty_claim_columns_safe <- function(con, table_name) {
  if (!dbExistsTable(con, table_name)) return(invisible(FALSE))

  dbExecute(con, sprintf("
  ALTER TABLE %s
  MODIFY source_file VARCHAR(255),
  MODIFY source_path VARCHAR(500),
  MODIFY 車牌 VARCHAR(30),
  MODIFY 更換零件名稱 VARCHAR(100),
  MODIFY 錯誤代碼 VARCHAR(100),
  MODIFY 主要工作代碼 VARCHAR(30),
  MODIFY 更換零件號碼 VARCHAR(50),
  MODIFY 原始損壞零件 VARCHAR(50),
  MODIFY 零件數量 VARCHAR(50)
  ", table_name))

  invisible(TRUE)
}

detect_header_row <- function(file_path, max_scan = 10) {
  raw_preview <- read_excel(
    path = file_path,
    col_names = FALSE,
    n_max = max_scan,
    col_types = "text"
  )

  for (i in seq_len(nrow(raw_preview))) {
    row_values <- raw_preview[i, ] %>%
      unlist(use.names = FALSE) %>%
      as.character() %>%
      str_trim()

    hit_n <- sum(key_headers %in% row_values, na.rm = TRUE)

    if (hit_n >= 2) return(i)
  }

  NA_integer_
}

read_warranty_by_names <- function(file_path) {
  cat("讀取中：", basename(file_path), "\n")

  header_row <- tryCatch(
    detect_header_row(file_path),
    error = function(e) NA_integer_
  )

  if (is.na(header_row)) {
    message("❌ 找不到欄名列：", file_path)
    return(NULL)
  }

  df <- tryCatch({
    read_excel(
      path = file_path,
      skip = header_row - 1,
      col_names = TRUE,
      col_types = "text"
    )
  }, error = function(e) {
    message("❌ 讀檔失敗：", file_path)
    return(NULL)
  })

  if (is.null(df) || nrow(df) == 0) return(NULL)

  names(df) <- names(df) %>%
    str_replace_all("[\r\n\t]", "") %>%
    str_trim()

  df %>%
    mutate(across(everything(), ~ str_replace_all(.x, "[\r\n\t]", ""))) %>%
    mutate(across(everything(), ~ str_trim(.x))) %>%
    mutate(
      source_file = basename(file_path),
      source_path = file_path
    )
}

parse_date_safe <- function(x) {
  x0 <- as.character(x) %>% str_trim()
  x0[x0 %in% c("", "NA", "NaN", "NULL")] <- NA_character_

  out <- rep(as.Date(NA), length(x0))

  suppressWarnings(num <- as.numeric(x0))
  is_excel_num <- !is.na(num) & num > 20000 & num < 80000
  out[is_excel_num] <- as.Date(num[is_excel_num], origin = "1899-12-30")

  x1 <- x0
  x1 <- str_replace_all(x1, "年", "-")
  x1 <- str_replace_all(x1, "月", "-")
  x1 <- str_replace_all(x1, "日", "")
  x1 <- str_replace_all(x1, "/", "-")
  x1 <- str_extract(x1, "\\d{4}-\\d{1,2}-\\d{1,2}")

  parsed <- suppressWarnings(ymd(x1))
  fill_idx <- is.na(out)
  out[fill_idx] <- parsed[fill_idx]

  out
}

parse_time_safe <- function(x) {
  x0 <- as.character(x) %>% str_trim()
  x0[x0 %in% c("", "NA", "NaN", "NULL")] <- NA_character_

  out <- rep(NA_character_, length(x0))

  suppressWarnings(num <- as.numeric(x0))
  is_excel_time <- !is.na(num) & num >= 0 & num < 1

  if (any(is_excel_time)) {
    secs <- round(num[is_excel_time] * 86400)
    hh <- secs %/% 3600
    mm <- (secs %% 3600) %/% 60
    ss <- secs %% 60
    out[is_excel_time] <- sprintf("%02d:%02d:%02d", hh, mm, ss)
  }

  x1 <- x0
  x1 <- str_extract(x1, "\\d{1,2}:\\d{2}(:\\d{2})?")

  need_sec <- !is.na(x1) & str_count(x1, ":") == 1
  x1[need_sec] <- paste0(x1[need_sec], ":00")

  fill_idx <- is.na(out)
  out[fill_idx] <- x1[fill_idx]

  suppressWarnings(as_hms(out))
}

combine_date_time <- function(date_vec, time_vec) {
  d <- parse_date_safe(date_vec)
  t <- parse_time_safe(time_vec)

  t_chr <- ifelse(is.na(t), NA_character_, as.character(t))

  dt_chr <- ifelse(
    is.na(d) | is.na(t_chr),
    NA_character_,
    paste(as.character(d), t_chr)
  )

  suppressWarnings(ymd_hms(dt_chr, tz = "Asia/Taipei"))
}

classify_case_type <- function(x) {
  x <- str_trim(as.character(x))

  case_when(
    is.na(x) | x == "" ~ NA_character_,
    str_detect(x, "[A-Za-z]") ~ "對策案件",
    TRUE ~ "保證內案件"
  )
}

parse_num_safe <- function(x) {
  x0 <- as.character(x) %>% stringr::str_trim()
  x0 <- stringr::str_replace_all(x0, "[^0-9.]", "")
  suppressWarnings(as.numeric(x0))
}

parse_amount_safe <- function(x) {
  x0 <- as.character(x) %>% stringr::str_trim()
  x0[x0 %in% c("", "NA", "NaN", "NULL")] <- NA_character_
  x0 <- stringr::str_replace_all(x0, "[^0-9.-]", "")
  suppressWarnings(as.numeric(x0))
}

clean_warranty_base <- function(df) {
  df %>%
    mutate(
      across(everything(), ~ na_if(.x, "")),
      申請單號碼 = str_replace_all(申請單號碼, "\\s+", "")
    ) %>%
    filter(!is.na(申請單號碼), 申請單號碼 != "")
}

transform_warranty <- function(df) {
  date_cols <- c(
    "申請日", "交車日", "開工日期",
    "完工日期", "修理日", "入廠日", "結帳日"
  )

  time_cols <- c("開工時間", "完工時間")

  date_cols_exist <- intersect(date_cols, names(df))
  time_cols_exist <- intersect(time_cols, names(df))

  amount_cols <- c(
    "更換零件金額",
    "工資",
    "外包金額",
    "申請總金額"
  )

  amount_cols_exist <- intersect(amount_cols, names(df))

  df %>%
    mutate(
      across(all_of(date_cols_exist), parse_date_safe),
      across(all_of(time_cols_exist), parse_time_safe)
    ) %>%
    mutate(
      開工_datetime = if (all(c("開工日期", "開工時間") %in% names(.))) {
        combine_date_time(開工日期, 開工時間)
      } else {
        as.POSIXct(NA)
      },
      完工_datetime = if (all(c("完工日期", "完工時間") %in% names(.))) {
        combine_date_time(完工日期, 完工時間)
      } else {
        as.POSIXct(NA)
      }
    ) %>%
    mutate(
      案件類型 = classify_case_type(主要工作代碼),
      里程數_num = parse_num_safe(里程數),
      車齡_年 = as.numeric(interval(交車日, 入廠日) / years(1)),
      保證分類 = case_when(
        is.na(車齡_年) | is.na(里程數_num) ~ NA_character_,
        車齡_年 <= 3 & 里程數_num <= 100000 ~ "310",
        車齡_年 <= 4 & 里程數_num <= 120000 ~ "412",
        TRUE ~ "超保"
      ),
      is_310 = as.numeric(保證分類 == "310"),
      is_412 = as.numeric(保證分類 == "412"),
      申請單號碼 = str_trim(申請單號碼),
      據點代號 = str_sub(申請單號碼, 1, 3),
      據點代號 = if_else(
        str_detect(據點代號, "^A\\d{2}$"),
        據點代號,
        NA_character_
      ),
      據點名稱 = case_when(
        據點代號 == "B01" ~ "Branch 01",
        據點代號 == "B02" ~ "Branch 02",
        據點代號 == "B03" ~ "Branch 03",
        據點代號 == "B04" ~ "Branch 04",
        據點代號 == "B05" ~ "Branch 05",
        TRUE ~ NA_character_
      )
    ) %>%
    mutate(
      across(all_of(amount_cols_exist), parse_amount_safe)
    ) %>%
    mutate(
      保證收入 = 申請總金額,
      零件占比 = if_else(!is.na(申請總金額) & 申請總金額 != 0,
                     更換零件金額 / 申請總金額,
                     NA_real_),
      工資占比 = if_else(!is.na(申請總金額) & 申請總金額 != 0,
                     工資 / 申請總金額,
                     NA_real_),
      外包占比 = if_else(!is.na(申請總金額) & 申請總金額 != 0,
                     外包金額 / 申請總金額,
                     NA_real_),
      年月 = floor_date(申請日, unit = "month"),
      ANALYSIS_YM = format(年月, "%Y-%m"),
      對策案件數 = as.numeric(案件類型 == "對策案件"),
      保證內案件數 = as.numeric(案件類型 == "保證內案件"),
      `310件數` = as.numeric(保證分類 == "310"),
      `412件數` = as.numeric(保證分類 == "412"),
      超保件數 = as.numeric(保證分類 == "超保")
    )
}

dedupe_warranty <- function(df) {
  df %>%
    arrange(desc(source_file)) %>%
    distinct(申請單號碼, .keep_all = TRUE)
}

build_warranty_monthly <- function(df) {
  monthly_branch <- df %>%
    filter(!is.na(年月), !is.na(據點代號)) %>%
    group_by(年月, 據點代號) %>%
    summarise(
      更換零件金額 = sum(更換零件金額, na.rm = TRUE),
      工資 = sum(工資, na.rm = TRUE),
      外包金額 = sum(外包金額, na.rm = TRUE),
      申請總金額 = sum(申請總金額, na.rm = TRUE),
      對策案件數 = sum(對策案件數, na.rm = TRUE),
      保證內案件數 = sum(保證內案件數, na.rm = TRUE),
      `310件數` = sum(`310件數`, na.rm = TRUE),
      `412件數` = sum(`412件數`, na.rm = TRUE),
      超保件數 = sum(超保件數, na.rm = TRUE),
      .groups = "drop"
    )

  monthly_total <- df %>%
    filter(!is.na(年月)) %>%
    group_by(年月) %>%
    summarise(
      更換零件金額 = sum(更換零件金額, na.rm = TRUE),
      工資 = sum(工資, na.rm = TRUE),
      外包金額 = sum(外包金額, na.rm = TRUE),
      申請總金額 = sum(申請總金額, na.rm = TRUE),
      對策案件數 = sum(對策案件數, na.rm = TRUE),
      保證內案件數 = sum(保證內案件數, na.rm = TRUE),
      `310件數` = sum(`310件數`, na.rm = TRUE),
      `412件數` = sum(`412件數`, na.rm = TRUE),
      超保件數 = sum(超保件數, na.rm = TRUE),
      .groups = "drop"
    ) %>%
    mutate(據點代號 = "Total") %>%
    select(年月, 據點代號, everything())

  bind_rows(monthly_branch, monthly_total) %>%
    arrange(年月, 據點代號) %>%
    mutate(
      據點名稱 = case_when(
        據點代號 == "B01" ~ "Branch 01",
        據點代號 == "B02" ~ "Branch 02",
        據點代號 == "B03" ~ "Branch 03",
        據點代號 == "B04" ~ "Branch 04",
        據點代號 == "B05" ~ "Branch 05",
        據點代號 == "Total" ~ "合計",
        TRUE ~ NA_character_
      )
    )
}

dbExecute(con, "
CREATE TABLE IF NOT EXISTS warranty_claim_import_log (
  source_path VARCHAR(700) PRIMARY KEY,
  source_file VARCHAR(255),
  file_size BIGINT,
  file_mtime DATETIME,
  imported_at DATETIME
)
")

file_list <- list.files(
  path = folder_path,
  pattern = "\\.(xls|xlsx)$",
  full.names = TRUE,
  recursive = TRUE,
  ignore.case = TRUE
)

if (length(file_list) == 0) {
  stop("找不到任何 Excel 檔案，請確認路徑。")
}

files_now <- tibble(
  source_path = file_list,
  source_file = basename(file_list),
  file_size = file.info(file_list)$size,
  file_mtime = as.POSIXct(file.info(file_list)$mtime)
)

import_log <- dbGetQuery(con, "
SELECT source_path, source_file, file_size, file_mtime
FROM warranty_claim_import_log
")

files_to_import <- files_now %>%
  left_join(import_log, by = "source_path", suffix = c("", "_old")) %>%
  filter(
    is.na(file_size_old) |
      file_size != file_size_old
  )

cat("\n====================\n")
cat("Warranty 全部檔案數：", length(file_list), "\n")
cat("Warranty 本次需匯入檔案數：", nrow(files_to_import), "\n")
cat("====================\n")

if (nrow(files_to_import) == 0) {
  cat("Warranty 沒有新檔案或更新檔案，不需匯入。\n")
} else {

  t_all <- Sys.time()

  cat("開始讀取 Warranty 新檔...\n")
  t0 <- Sys.time()

  df_list <- map(files_to_import$source_path, read_warranty_by_names)
  df_new_raw <- bind_rows(df_list)

  cat("讀取 Warranty 新檔完成：", difftime(Sys.time(), t0, units = "secs"), "秒\n")

  if (nrow(df_new_raw) == 0) {
    stop("本次需匯入的 Warranty 檔案沒有成功讀到資料。")
  }

  cat("清理與轉換 Warranty 新檔...\n")
  t1 <- Sys.time()

  df_new_raw <- df_new_raw %>%
    clean_warranty_base() %>%
    transform_warranty()

  cat("清理與轉換完成：", difftime(Sys.time(), t1, units = "secs"), "秒\n")

  if (dbExistsTable(con, "warranty_claim_raw")) {
    cat("刪除舊 warranty_claim_raw records...\n")
    t2 <- Sys.time()

    for (p in files_to_import$source_path) {
      dbExecute(
        con,
        "DELETE FROM warranty_claim_raw WHERE source_path = ?",
        params = list(p)
      )
    }

    cat("刪除舊 warranty_claim_raw 完成：", difftime(Sys.time(), t2, units = "secs"), "秒\n")
  }

  cat("寫入 warranty_claim_raw...\n")
  t3 <- Sys.time()

  if (!dbExistsTable(con, "warranty_claim_raw")) {
    dbWriteTable(
      con,
      "warranty_claim_raw",
      df_new_raw,
      overwrite = TRUE
    )
  } else {
    modify_warranty_claim_columns_safe(con, "warranty_claim_raw")

    dbWriteTable(
      con,
      "warranty_claim_raw",
      df_new_raw,
      append = TRUE
    )
  }

  modify_warranty_claim_columns_safe(con, "warranty_claim_raw")

  cat("寫入 warranty_claim_raw 完成：", difftime(Sys.time(), t3, units = "secs"), "秒\n")

  create_index_safe(con, "
  CREATE INDEX idx_warranty_claim_raw_key
  ON warranty_claim_raw (申請單號碼)
  ")

  affected_keys <- df_new_raw %>%
    distinct(申請單號碼)

  cat("Warranty affected keys 筆數：", nrow(affected_keys), "\n")

  if (!dbExistsTable(con, "warranty_claim_affected_keys")) {
    dbWriteTable(
      con,
      "warranty_claim_affected_keys",
      affected_keys,
      overwrite = TRUE
    )
  } else {
    dbExecute(con, "TRUNCATE TABLE warranty_claim_affected_keys")
    dbWriteTable(
      con,
      "warranty_claim_affected_keys",
      affected_keys,
      append = TRUE
    )
  }

  create_index_safe(con, "
  CREATE INDEX idx_warranty_claim_affected_keys_key
  ON warranty_claim_affected_keys (申請單號碼)
  ")

  cat("讀取 Warranty affected raw...\n")
  t4 <- Sys.time()

  df_affected_raw <- dbGetQuery(con, "
  SELECT r.*
  FROM warranty_claim_raw r
  JOIN warranty_claim_affected_keys k
    ON r.申請單號碼 = k.申請單號碼
  ")

  cat("讀取 Warranty affected raw 完成：", difftime(Sys.time(), t4, units = "secs"), "秒\n")

  cat("重算 Warranty clean records...\n")
  t5 <- Sys.time()

  df_clean_new <- df_affected_raw %>%
    transform_warranty() %>%
    dedupe_warranty()

  cat("重算 Warranty clean 完成：", difftime(Sys.time(), t5, units = "secs"), "秒\n")

  if (dbExistsTable(con, "warranty_claim_clean")) {

    create_index_safe(con, "
    CREATE INDEX idx_warranty_claim_clean_key
    ON warranty_claim_clean (申請單號碼)
    ")

    cat("刪除受影響 warranty_claim_clean records...\n")
    t6 <- Sys.time()

    dbExecute(con, "
    DELETE c
    FROM warranty_claim_clean c
    JOIN warranty_claim_affected_keys k
      ON c.申請單號碼 = k.申請單號碼
    ")

    cat("刪除受影響 warranty_claim_clean 完成：", difftime(Sys.time(), t6, units = "secs"), "秒\n")

    cat("寫入 warranty_claim_clean...\n")
    t7 <- Sys.time()

    dbWriteTable(
      con,
      "warranty_claim_clean",
      df_clean_new,
      append = TRUE
    )

    cat("寫入 warranty_claim_clean 完成：", difftime(Sys.time(), t7, units = "secs"), "秒\n")

  } else {

    cat("建立 warranty_claim_clean...\n")
    t7 <- Sys.time()

    dbWriteTable(
      con,
      "warranty_claim_clean",
      df_clean_new,
      overwrite = TRUE
    )

    cat("建立 warranty_claim_clean 完成：", difftime(Sys.time(), t7, units = "secs"), "秒\n")
  }

  modify_warranty_claim_columns_safe(con, "warranty_claim_clean")

  affected_months <- df_clean_new %>%
    filter(!is.na(年月)) %>%
    distinct(年月)

  if (nrow(affected_months) > 0) {
    cat("重算 Warranty affected monthly...\n")
    t8 <- Sys.time()

    if (!dbExistsTable(con, "warranty_claim_affected_months")) {
      dbWriteTable(
        con,
        "warranty_claim_affected_months",
        affected_months,
        overwrite = TRUE
      )
    } else {
      dbExecute(con, "TRUNCATE TABLE warranty_claim_affected_months")
      dbWriteTable(
        con,
        "warranty_claim_affected_months",
        affected_months,
        append = TRUE
      )
    }

    df_monthly_source <- dbGetQuery(con, "
    SELECT c.*
    FROM warranty_claim_clean c
    JOIN warranty_claim_affected_months m
      ON c.年月 = m.年月
    ")

    monthly_df <- build_warranty_monthly(df_monthly_source)

    if (dbExistsTable(con, "warranty_claim_monthly")) {
      dbExecute(con, "
      DELETE m
      FROM warranty_claim_monthly m
      JOIN warranty_claim_affected_months a
        ON m.年月 = a.年月
      ")

      dbWriteTable(
        con,
        "warranty_claim_monthly",
        monthly_df,
        append = TRUE
      )
    } else {
      dbWriteTable(
        con,
        "warranty_claim_monthly",
        monthly_df,
        overwrite = TRUE
      )
    }

    cat("重算 Warranty affected monthly 完成：", difftime(Sys.time(), t8, units = "secs"), "秒\n")
  }

  cat("更新 Warranty import log...\n")
  t9 <- Sys.time()

  for (i in seq_len(nrow(files_to_import))) {
    dbExecute(
      con,
      "
      REPLACE INTO warranty_claim_import_log
      (source_path, source_file, file_size, file_mtime, imported_at)
      VALUES (?, ?, ?, ?, NOW())
      ",
      params = list(
        files_to_import$source_path[i],
        files_to_import$source_file[i],
        files_to_import$file_size[i],
        files_to_import$file_mtime[i]
      )
    )
  }

  cat("更新 Warranty import log 完成：", difftime(Sys.time(), t9, units = "secs"), "秒\n")

  cat("\n====================\n")
  cat("Warranty 本次新增/更新 raw 筆數：", nrow(df_new_raw), "\n")
  cat("Warranty 本次重算 clean 筆數：", nrow(df_clean_new), "\n")
  cat("Warranty Incremental ETL 總耗時：", difftime(Sys.time(), t_all, units = "secs"), "秒\n")
  cat("====================\n")
}


#------------------------
#CSI
close_mariadb(con)
con <- connect_mariadb(Sys.getenv("SURVEY_DATABASE", "customer_experience"))

#------------------------
# Survey Incremental ETL
#------------------------

folder_path <- get_required_env("SURVEY_SOURCE_DIR")

key_headers <- c("專案代碼", "車牌號碼", "工單號碼", "據點名稱")

create_index_safe <- function(con, sql) {
  tryCatch(
    dbExecute(con, sql),
    error = function(e) {
      if (grepl("Duplicate key name", e$message)) {
        message("Index 已存在，略過。")
      } else {
        message("Index 建立失敗：", e$message)
      }
    }
  )
}

detect_header_row <- function(file_path, max_scan = 10) {
  raw_preview <- read_excel(
    path = file_path,
    col_names = FALSE,
    n_max = max_scan,
    col_types = "text"
  )

  for (i in seq_len(nrow(raw_preview))) {
    row_values <- raw_preview[i, ] %>%
      unlist(use.names = FALSE) %>%
      as.character() %>%
      str_trim()

    hit_n <- sum(key_headers %in% row_values, na.rm = TRUE)

    if (hit_n >= 2) return(i)
  }

  NA_integer_
}

parse_num_safe <- function(x) {
  x_chr <- as.character(x) %>% str_trim()
  x_chr[x_chr %in% c("", "NA", "NaN", "-", "—")] <- NA
  x_chr <- str_replace_all(x_chr, ",", "")
  x_num <- str_extract(x_chr, "-?\\d+\\.?\\d*")
  suppressWarnings(as.numeric(x_num))
}

parse_dt_safe <- function(x) {
  x_chr <- as.character(x) %>% str_trim()
  x_chr[x_chr %in% c("", "NA", "NaN", "-", "—")] <- NA

  suppressWarnings(
    parse_date_time(
      x_chr,
      orders = c(
        "ymd HMS", "Y/m/d H:M:S", "Y-m-d H:M:S",
        "ymd HM",  "Y/m/d H:M",   "Y-m-d H:M",
        "ymd",     "Y/m/d",       "Y-m-d"
      )
    )
  )
}

parse_date_safe <- function(x) {
  as_date(parse_dt_safe(x))
}

read_CSIDATA_by_names <- function(file_path) {
  cat("讀取中：", basename(file_path), "\n")

  header_row <- tryCatch(
    detect_header_row(file_path),
    error = function(e) NA_integer_
  )

  if (is.na(header_row)) {
    message("❌ 找不到欄名列：", file_path)
    return(NULL)
  }

  df <- tryCatch({
    read_excel(
      path = file_path,
      skip = header_row - 1,
      col_names = TRUE,
      col_types = "text"
    )
  }, error = function(e) {
    message("❌ 讀檔失敗：", file_path)
    return(NULL)
  })

  if (is.null(df) || nrow(df) == 0) return(NULL)

  names(df) <- names(df) %>%
    str_replace_all("[\r\n\t]", "") %>%
    str_trim()

  df <- df %>%
    mutate(across(everything(), ~ str_replace_all(.x, "[\r\n\t]", ""))) %>%
    mutate(across(everything(), ~ str_trim(.x))) %>%
    mutate(
      source_file = basename(file_path),
      source_path = file_path
    )

  df
}

clean_survey_base <- function(df) {
  df %>%
    filter(!is.na(工單號碼)) %>%
    mutate(
      據點名稱 = str_trim(as.character(據點名稱)),
      車牌號碼 = str_trim(as.character(車牌號碼)),
      工單號碼 = str_replace_all(as.character(工單號碼), "[\r\n\t]", ""),
      工單號碼 = str_trim(工單號碼),
      車名 = str_trim(as.character(車名)),
      入廠日 = parse_date_safe(入廠日)
    ) %>%
    filter(!is.na(工單號碼), 工單號碼 != "")
}

dedupe_csi <- function(df) {
  df %>%
    mutate(
      簡訊發送_parsed = parse_dt_safe(簡訊發送),
      LINE發送_parsed = parse_dt_safe(LINE發送),
      點開簡訊時間_parsed = parse_dt_safe(點開簡訊時間),
      填寫問卷時間_parsed = parse_dt_safe(填寫問卷時間),
      has_response = !is.na(填寫問卷時間_parsed),
      latest_contact_time = pmax(
        簡訊發送_parsed,
        LINE發送_parsed,
        點開簡訊時間_parsed,
        na.rm = TRUE
      ),
      latest_contact_time = if_else(
        is.infinite(as.numeric(latest_contact_time)),
        as.POSIXct(NA),
        latest_contact_time
      )
    ) %>%
    group_by(據點名稱, 車牌號碼, 工單號碼, 車名, 入廠日) %>%
    arrange(
      desc(has_response),
      desc(填寫問卷時間_parsed),
      desc(latest_contact_time),
      desc(source_file),
      .by_group = TRUE
    ) %>%
    slice(1) %>%
    ungroup() %>%
    select(
      -簡訊發送_parsed,
      -LINE發送_parsed,
      -點開簡訊時間_parsed,
      -填寫問卷時間_parsed,
      -latest_contact_time,
      -has_response
    )
}

# 建立 import log
dbExecute(con, "
CREATE TABLE IF NOT EXISTS survey_import_log (
  source_path VARCHAR(700) PRIMARY KEY,
  source_file VARCHAR(255),
  file_size BIGINT,
  file_mtime DATETIME,
  imported_at DATETIME
)
")

file_list <- list.files(
  path = folder_path,
  pattern = "\\.(xls|xlsx)$",
  full.names = TRUE,
  recursive = TRUE,
  ignore.case = TRUE
)

if (length(file_list) == 0) {
  stop("找不到任何 Excel 檔案，請確認路徑。")
}

files_now <- tibble(
  source_path = file_list,
  source_file = basename(file_list),
  file_size = file.info(file_list)$size,
  file_mtime = as.POSIXct(file.info(file_list)$mtime)
)

import_log <- dbGetQuery(con, "
SELECT source_path, source_file, file_size, file_mtime
FROM survey_import_log
")

# 先只用 file_size 判斷，避免 mtime 時區/秒數誤差造成每次重讀
files_to_import <- files_now %>%
  left_join(import_log, by = "source_path", suffix = c("", "_old")) %>%
  filter(
    is.na(file_size_old) |
      file_size != file_size_old
  )

cat("\n====================\n")
cat("全部檔案數：", length(file_list), "\n")
cat("本次需匯入檔案數：", nrow(files_to_import), "\n")
cat("====================\n")

if (nrow(files_to_import) == 0) {
  cat("沒有新檔案或更新檔案，不需匯入。\n")
} else {

  t_all <- Sys.time()

  cat("開始讀取新檔...\n")
  t0 <- Sys.time()

  df_list <- map(files_to_import$source_path, read_CSIDATA_by_names)
  df_new <- bind_rows(df_list)

  cat("讀取新檔完成：", difftime(Sys.time(), t0, units = "secs"), "秒\n")

  if (nrow(df_new) == 0) {
    stop("本次需匯入的檔案沒有成功讀到資料。")
  }

  cat("清理新檔...\n")
  t1 <- Sys.time()

  df_new <- clean_survey_base(df_new)

  cat("清理完成：", difftime(Sys.time(), t1, units = "secs"), "秒\n")

  if (dbExistsTable(con, "survey_raw")) {
    cat("刪除舊 raw records...\n")
    t2 <- Sys.time()

    for (p in files_to_import$source_path) {
      dbExecute(
        con,
        "DELETE FROM survey_raw WHERE source_path = ?",
        params = list(p)
      )
    }

    cat("刪除舊 raw 完成：", difftime(Sys.time(), t2, units = "secs"), "秒\n")
  }

  cat("寫入 survey_raw...\n")
  t3 <- Sys.time()

  dbWriteTable(
    con,
    "survey_raw",
    df_new,
    append = TRUE
  )

  cat("寫入 survey_raw 完成：", difftime(Sys.time(), t3, units = "secs"), "秒\n")

  create_index_safe(con, "
  CREATE INDEX idx_survey_raw_key
  ON survey_raw (據點名稱, 車牌號碼, 工單號碼, 車名, 入廠日)
  ")
  cat("建立 affected keys...\n")

  affected_keys <- df_new %>%
    distinct(據點名稱, 車牌號碼, 工單號碼, 車名, 入廠日)

  cat("affected keys 筆數：", nrow(affected_keys), "\n")

  cat("寫入 survey_affected_keys...\n")
  t_keys <- Sys.time()

  if (!dbExistsTable(con, "survey_affected_keys")) {
    dbWriteTable(
      con,
      "survey_affected_keys",
      affected_keys,
      overwrite = TRUE
    )
  } else {
    dbExecute(con, "TRUNCATE TABLE survey_affected_keys")
    dbWriteTable(
      con,
      "survey_affected_keys",
      affected_keys,
      append = TRUE
    )
  }

  cat("寫入 survey_affected_keys 完成：", difftime(Sys.time(), t_keys, units = "secs"), "秒\n")

  create_index_safe(con, "
  CREATE INDEX idx_survey_affected_keys_key
  ON survey_affected_keys (據點名稱, 車牌號碼, 工單號碼, 車名, 入廠日)
  ")

  cat("讀取 affected raw...\n")
  t4 <- Sys.time()

  df_affected_raw <- dbGetQuery(con, "
  SELECT r.*
  FROM survey_raw r
  JOIN survey_affected_keys k
    ON r.據點名稱 = k.據點名稱
   AND r.車牌號碼 = k.車牌號碼
   AND r.工單號碼 = k.工單號碼
   AND r.車名 = k.車名
   AND r.入廠日 = k.入廠日
  ")

  cat("讀取 affected raw 完成：", difftime(Sys.time(), t4, units = "secs"), "秒\n")

  cat("開始 dedupe...\n")
  t5 <- Sys.time()

  df_clean_new <- dedupe_csi(df_affected_raw)

  cat("dedupe 完成：", difftime(Sys.time(), t5, units = "secs"), "秒\n")

  question_cols <- grep("^[0-9]+-", names(df_clean_new), value = TRUE)
  score_questions <- question_cols[!grepl("原因|改進|建議|類別", question_cols)]

  date_cols <- c("簡訊發送", "LINE發送", "點開簡訊時間", "填寫問卷時間", "轉回CSI專案日期")
  date_only_cols <- c("入廠日")
  num_cols <- c("滿意度總分", "落實度總分", "高滿意", "低滿意", "A+落實", score_questions)
  char_cols <- c("服務專員代碼", "據點代碼", "車牌號碼", "工單號碼", "專案代碼")

  cat("欄位型態轉換...\n")
  t6 <- Sys.time()

  df_clean_new <- df_clean_new %>%
    mutate(
      across(any_of(date_cols), parse_dt_safe),
      across(any_of(date_only_cols), parse_date_safe),
      across(any_of(num_cols), parse_num_safe),
      across(any_of(char_cols), as.character)
    ) %>%
    mutate(
      是否回函 = if_else(!is.na(填寫問卷時間), 1L, 0L),
      月份 = floor_date(入廠日, "month")
    )

  cat("欄位型態轉換完成：", difftime(Sys.time(), t6, units = "secs"), "秒\n")

  if (dbExistsTable(con, "survey_clean")) {

    create_index_safe(con, "
    CREATE INDEX idx_survey_clean_key
    ON survey_clean (據點名稱, 車牌號碼, 工單號碼, 車名, 入廠日)
    ")

    cat("刪除受影響 clean records...\n")
    t7 <- Sys.time()

    dbExecute(con, "
    DELETE c
    FROM survey_clean c
    JOIN survey_affected_keys k
      ON c.據點名稱 = k.據點名稱
     AND c.車牌號碼 = k.車牌號碼
     AND c.工單號碼 = k.工單號碼
     AND c.車名 = k.車名
     AND c.入廠日 = k.入廠日
    ")

    cat("刪除受影響 clean 完成：", difftime(Sys.time(), t7, units = "secs"), "秒\n")

    cat("寫入 survey_clean...\n")
    t8 <- Sys.time()

    dbWriteTable(
      con,
      "survey_clean",
      df_clean_new,
      append = TRUE
    )

    cat("寫入 survey_clean 完成：", difftime(Sys.time(), t8, units = "secs"), "秒\n")

  } else {

    cat("建立 survey_clean...\n")
    t8 <- Sys.time()

    dbWriteTable(
      con,
      "survey_clean",
      df_clean_new,
      overwrite = TRUE
    )

    cat("建立 survey_clean 完成：", difftime(Sys.time(), t8, units = "secs"), "秒\n")
  }

  cat("更新 import log...\n")
  t9 <- Sys.time()

  for (i in seq_len(nrow(files_to_import))) {
    dbExecute(
      con,
      "
      REPLACE INTO survey_import_log
      (source_path, source_file, file_size, file_mtime, imported_at)
      VALUES (?, ?, ?, ?, NOW())
      ",
      params = list(
        files_to_import$source_path[i],
        files_to_import$source_file[i],
        files_to_import$file_size[i],
        files_to_import$file_mtime[i]
      )
    )
  }

  cat("更新 import log 完成：", difftime(Sys.time(), t9, units = "secs"), "秒\n")

  cat("\n====================\n")
  cat("本次新增/更新 raw 筆數：", nrow(df_new), "\n")
  cat("本次重算 clean 筆數：", nrow(df_clean_new), "\n")
  cat("Survey Incremental ETL 總耗時：", difftime(Sys.time(), t_all, units = "secs"), "秒\n")
  cat("====================\n")
}

dbGetQuery(con, "SHOW TABLES;")
dbGetQuery(con, "SELECT COUNT(*) AS n FROM survey_clean;")



# Retention Data
close_mariadb(con)
con <- connect_mariadb(Sys.getenv("RETENTION_DATABASE", "retention_analytics"))

# =========================
# 0) 路徑與檔案清單
# =========================
folder <- get_required_env("RETENTION_SOURCE_DIR")

files_all <- list.files(
  path = folder,
  pattern = "^\\d{4}-(0[1-9]|1[0-2]) DATA\\.xlsx$",
  full.names = TRUE,
  recursive = TRUE
) %>%
  .[!grepl("^~\\$", basename(.))] %>%   # 排除 Excel 暫存檔
  sort()

if (length(files_all) == 0) {
  stop("找不到任何 YYYY-MM DATA.xlsx 檔案，請確認資料夾結構與檔名。")
}

print(files_all)


# =========================
# 1) 安全日期解析（支援：Date / Excel序號(數字或字串) / 一般日期字串）
# =========================
parse_excel_date_safe <- function(x){
  if (inherits(x, "Date")) return(x)

  x_chr <- str_trim(as.character(x))
  x_chr[x_chr %in% c("", "NA", "N/A", "NULL")] <- NA_character_

  out <- rep(as.Date(NA), length(x_chr))

  # Excel 序號（即使讀成字串 "45567" 也能轉）
  is_serial <- !is.na(x_chr) & str_detect(x_chr, "^\\d+$")
  if (any(is_serial)) {
    serial_num <- suppressWarnings(as.numeric(x_chr[is_serial]))
    ok <- !is.na(serial_num) & serial_num >= 20000 & serial_num <= 80000
    idx <- which(is_serial)[ok]
    if (length(idx) > 0) {
      out[idx] <- as.Date(as.numeric(x_chr[idx]), origin = "1899-12-30")
    }
  }

  # 其他格式日期字串
  idx2 <- which(is.na(out) & !is.na(x_chr))
  if (length(idx2) > 0) {
    parsed <- suppressWarnings(
      parse_date_time(
        x_chr[idx2],
        orders = c("Ymd", "Y/m/d", "Y-m-d", "Ymd HMS", "Y/m/d HMS", "Y-m-d HMS"),
        tz = "UTC"
      )
    )
    out[idx2] <- as.Date(parsed)
  }

  out
}

# =========================
# 2) 安全數字解析（里程常會有逗號/空白/雜字）
# =========================
parse_num_safe <- function(x){
  x_chr <- as.character(x)
  x_chr <- str_replace_all(x_chr, "[^0-9.]", "")
  suppressWarnings(as.numeric(x_chr))
}

# =========================
# 3) 由檔名推該月「月末日」
#    2025-03 DATA.xlsx → month_end = 2025-03-31
# =========================
get_month_end_from_filename <- function(fp){
  ym <- str_match(basename(fp), "^(\\d{4})-(\\d{2})")[,2:3]
  if (any(is.na(ym))) stop(paste("檔名無法解析年月：", basename(fp)))
  month_start <- as.Date(paste0(ym[1], "-", ym[2], "-01"))
  ceiling_date(month_start, "month") - days(1)
}

# =========================
# 4) 單檔處理：算車齡 + 各據點 CR / UIO412 / UIO310
# =========================
process_one_file <- function(fp){

  month_end <- get_month_end_from_filename(fp)
  ym <- format(month_end, "%Y-%m")


  # 全欄位讀成 text：避免每個月型別不一致
  df <- read_excel(fp, col_types = "text") %>%
    mutate(
      年月 = ym,
      月末日 = month_end,

      保有BRNH = str_trim(as.character(保有BRNH)),

      # ✅ CR 判斷改看「保有狀況」，完全不看 CR BRNH
      保有狀況 = str_trim(as.character(保有BRNH)),
      is_cr = str_to_upper(保有BRNH) == "保有",

      交車日 = parse_excel_date_safe(交車日),
      上次回廠里程 = parse_num_safe(`上次回廠里程`),

      車齡_年 = as.numeric(interval(交車日, month_end) / years(1)),

      # 412：保有BRNH + 車齡<=4 + 里程<=120000
      is_uio412 = !is.na(保有BRNH) & 保有BRNH != "" &
        !is.na(車齡_年) & 車齡_年 <= 4 &
        !is.na(上次回廠里程) & 上次回廠里程 <= 120000,

      # 310：保有BRNH + 車齡<=3 + 里程<=100000
      is_uio310 = !is.na(保有BRNH) & 保有BRNH != "" &
        !is.na(車齡_年) & 車齡_年 <= 3 &
        !is.na(上次回廠里程) & 上次回廠里程 <= 100000
    )
  summary_by_branch <- df %>%
    filter(!is.na(保有BRNH), 保有BRNH != "") %>%
    mutate(保有BRNH = paste0("A", 保有BRNH)) %>%
    group_by(年月, 保有BRNH) %>%
    summarise(
      保有台數 = n(),
      `412保證UIO持有量` = sum(is_uio412, na.rm = TRUE),
      `310保證UIO持有量` = sum(is_uio310, na.rm = TRUE),
      .groups = "drop"
    ) %>%
    arrange(年月, 保有BRNH)

  list(df_with_age = df, summary_by_branch = summary_by_branch)
}
create_index_safe <- function(con, sql) {
  tryCatch(
    dbExecute(con, sql),
    error = function(e) {
      if (grepl("Duplicate key name", e$message)) {
        message("Index 已存在，略過。")
      } else {
        message("Index 建立失敗：", e$message)
      }
    }
  )
}

# =========================
# 5) Incremental ETL：只重算新增/更新檔案對應月份
# =========================
dbExecute(con, "
CREATE TABLE IF NOT EXISTS retention_data_import_log (
  source_path VARCHAR(700) PRIMARY KEY,
  source_file VARCHAR(255),
  file_size BIGINT,
  file_mtime DATETIME,
  imported_at DATETIME
)
")

files_now <- tibble(
  source_path = files_all,
  source_file = basename(files_all),
  file_size = file.info(files_all)$size,
  file_mtime = as.POSIXct(file.info(files_all)$mtime),
  年月 = str_match(basename(files_all), "^(\\d{4}-\\d{2})")[, 2]
)

import_log <- dbGetQuery(con, "
SELECT source_path, source_file, file_size, file_mtime
FROM retention_data_import_log
")

files_to_import <- files_now %>%
  left_join(import_log, by = "source_path", suffix = c("", "_old")) %>%
  filter(
    is.na(file_size_old) |
      file_size != file_size_old
  )

cat("\n====================\n")
cat("Retention Data 全部檔案數：", length(files_all), "\n")
cat("Retention Data 本次需匯入檔案數：", nrow(files_to_import), "\n")
cat("====================\n")

if (nrow(files_to_import) == 0) {
  cat("Retention Data 沒有新檔案或更新檔案，不需匯入。\n")
} else {

  t_all <- Sys.time()

  result_list <- setNames(
    map(files_to_import$source_path, process_one_file),
    files_to_import$source_file
  )

  all_branch_summary <- map_dfr(result_list, "summary_by_branch")
  print(all_branch_summary)

  B01_B05_summary <- all_branch_summary %>%
    filter(保有BRNH %in% c("B01", "B02", "B03", "B04", "B05"))
  print(B01_B05_summary)

  all_detail_with_age <- map_dfr(result_list, "df_with_age")

  max_age <- all_detail_with_age %>%
    filter(!is.na(車齡_年)) %>%
    summarise(max_age = max(floor(車齡_年))) %>%
    pull(max_age)

  affected_months <- files_to_import %>%
    distinct(年月)

  if (!dbExistsTable(con, "retention_data_affected_months")) {
    dbWriteTable(
      con,
      "retention_data_affected_months",
      affected_months,
      overwrite = TRUE
    )
  } else {
    dbExecute(con, "TRUNCATE TABLE retention_data_affected_months")
    dbWriteTable(
      con,
      "retention_data_affected_months",
      affected_months,
      append = TRUE
    )
  }

  if (dbExistsTable(con, "retention_data_clean")) {
    create_index_safe(con, "
    CREATE INDEX idx_retention_data_clean_ym
    ON retention_data_clean (年月)
    ")

    dbExecute(con, "
    DELETE c
    FROM retention_data_clean c
    JOIN retention_data_affected_months m
      ON c.年月 = m.年月
    ")

    dbWriteTable(
      con,
      "retention_data_clean",
      all_detail_with_age,
      append = TRUE
    )
  } else {
    dbWriteTable(
      con,
      "retention_data_clean",
      all_detail_with_age,
      overwrite = TRUE
    )
  }

  if (dbExistsTable(con, "retention_data_monthly")) {
    create_index_safe(con, "
    CREATE INDEX idx_retention_data_monthly_ym
    ON retention_data_monthly (年月)
    ")

    dbExecute(con, "
    DELETE c
    FROM retention_data_monthly c
    JOIN retention_data_affected_months m
      ON c.年月 = m.年月
    ")

    dbWriteTable(
      con,
      "retention_data_monthly",
      B01_B05_summary,
      append = TRUE
    )
  } else {
    dbWriteTable(
      con,
      "retention_data_monthly",
      B01_B05_summary,
      overwrite = TRUE
    )
  }

  for (i in seq_len(nrow(files_to_import))) {
    dbExecute(
      con,
      "
      REPLACE INTO retention_data_import_log
      (source_path, source_file, file_size, file_mtime, imported_at)
      VALUES (?, ?, ?, ?, NOW())
      ",
      params = list(
        files_to_import$source_path[i],
        files_to_import$source_file[i],
        files_to_import$file_size[i],
        files_to_import$file_mtime[i]
      )
    )
  }

  cat("\n====================\n")
  cat("Retention Data 本次重算月份數：", nrow(affected_months), "\n")
  cat("Retention Data 本次 clean 筆數：", nrow(all_detail_with_age), "\n")
  cat("Retention Data 本次 monthly 筆數：", nrow(B01_B05_summary), "\n")
  cat("Retention Data Incremental ETL 總耗時：", difftime(Sys.time(), t_all, units = "secs"), "秒\n")
  cat("====================\n")
}# =========================
# 8) 確認
# =========================
dbGetQuery(con, "SHOW TABLES;")

dbGetQuery(con, "
SELECT COUNT(*) AS n
FROM retention_data_clean;
")

dbGetQuery(con, "
SELECT *
FROM retention_data_monthly
LIMIT 10;
")





#------------------------
# SERVICE RECORD / ServiceArchive
#------------------------
close_mariadb(con)
con <- connect_mariadb(Sys.getenv("SERVICE_DATABASE", "service_analytics"))

run_service_visit_incremental <- function(con, zip_dir) {

  create_index_safe <- function(con, sql) {
    tryCatch(
      dbExecute(con, sql),
      error = function(e) {
        if (grepl("Duplicate key name", e$message)) {
          message("Index 已存在，略過。")
        } else {
          message("Index 建立失敗：", e$message)
        }
      }
    )
  }

  dbExecute(con, "
  CREATE TABLE IF NOT EXISTS service_visit_import_log (
    source_zip_path VARCHAR(700) PRIMARY KEY,
    source_zip VARCHAR(255),
    file_size BIGINT,
    file_mtime DATETIME,
    imported_at DATETIME
  )
  ")

  zip_files <- list.files(
    zip_dir,
    pattern = "\\.zip$",
    full.names = TRUE,
    recursive = TRUE,
    ignore.case = TRUE
  )

  if (length(zip_files) == 0) {
    cat("Service Visit 找不到任何 ZIP 檔案，不需匯入。\n")
    return(invisible(NULL))
  }

  files_now <- tibble(
    source_zip_path = zip_files,
    source_zip = basename(zip_files),
    file_size = file.info(zip_files)$size,
    file_mtime = as.POSIXct(file.info(zip_files)$mtime)
  )

  import_log <- dbGetQuery(con, "
  SELECT source_zip_path, source_zip, file_size, file_mtime
  FROM service_visit_import_log
  ")

  files_to_import <- files_now %>%
    left_join(import_log, by = "source_zip_path", suffix = c("", "_old")) %>%
    filter(
      is.na(file_size_old) |
        file_size != file_size_old
    )

  cat("\n====================\n")
  cat("Service Visit ZIP 全部檔案數：", length(zip_files), "\n")
  cat("Service Visit 本次需匯入 ZIP 數：", nrow(files_to_import), "\n")
  cat("====================\n")

  if (nrow(files_to_import) == 0) {
    cat("Service Visit 沒有新 ZIP 或更新 ZIP，不需匯入。\n")
    return(invisible(NULL))
  }

  unzip_ps_ascii <- function(zip_path, exdir) {
    dir.create(exdir, showWarnings = FALSE, recursive = TRUE)

    zip_tmp <- file.path(tempdir(), paste0("zip_", sample.int(1e9, 1), ".zip"))
    ok <- file.copy(zip_path, zip_tmp, overwrite = TRUE)
    if (!ok) stop("複製 ZIP 失敗：", zip_path)

    on.exit(unlink(zip_tmp, force = TRUE), add = TRUE)

    ps_cmd <- sprintf(
      "Expand-Archive -LiteralPath %s -DestinationPath %s -Force",
      shQuote(zip_tmp),
      shQuote(exdir)
    )

    out <- system2(
      "powershell",
      args = c("-NoProfile", "-NonInteractive", "-Command", ps_cmd),
      stdout = TRUE,
      stderr = TRUE
    )

    if (length(list.files(exdir, recursive = TRUE, all.files = TRUE)) == 0) {
      stop("PowerShell 解壓失敗：", basename(zip_path), "\n", paste(out, collapse = "\n"))
    }

    invisible(TRUE)
  }

  read_excels_from_zip <- function(zip_path, skip = 0) {
    tmp <- file.path(tempdir(), paste0("unz_", sample.int(1e9, 1)))
    dir.create(tmp, showWarnings = FALSE, recursive = TRUE)
    on.exit(unlink(tmp, recursive = TRUE, force = TRUE), add = TRUE)

    unzip_ps_ascii(zip_path, tmp)

    xls_files <- list.files(
      tmp,
      pattern = "\\.(xls|xlsx)$",
      full.names = TRUE,
      recursive = TRUE,
      ignore.case = TRUE
    )

    if (length(xls_files) == 0) return(tibble())

    bind_rows(lapply(xls_files, function(f) {
      read_excel(f, skip = skip, col_types = "text") %>%
        mutate(
          source_zip_path = zip_path,
          source_zip = basename(zip_path),
          source_excel = basename(f)
        )
    }))
  }

  plate_norm <- function(x) {
    x %>%
      as.character() %>%
      str_trim() %>%
      str_to_upper() %>%
      str_replace_all("[\\s\\-]", "") %>%
      na_if("")
  }

  dedupe_service_visit <- function(df) {
    business_cols <- setdiff(
      names(df),
      c("source_zip", "source_zip_path", "source_excel")
    )

    df %>%
      distinct(across(all_of(business_cols)), .keep_all = TRUE)
  }

  clean_service_visit <- function(df) {
    df %>%
      mutate(
        across(everything(), ~ str_replace_all(as.character(.x), "[\r\n\t]", "")),
        across(everything(), ~ str_trim(.x)),
        plate_clean = plate_norm(車牌),
        入廠日 = parse_date_safe(入廠日),
        交車日 = parse_date_safe(交車日),
        銷售金額 = parse_amount_safe(銷售金額)
      )
  }

  t_all <- Sys.time()

  df_list <- lapply(files_to_import$source_zip_path, function(z) {
    tryCatch(
      read_excels_from_zip(z, skip = 0),
      error = function(e) {
        message("❌ 失敗：", basename(z), " | ", e$message)
        tibble()
      }
    )
  })

  df_new <- bind_rows(df_list)

  if (nrow(df_new) == 0) {
    stop("本次 Service Visit ZIP 沒有成功讀到資料。")
  }

  df_new <- clean_service_visit(df_new)

  if (dbExistsTable(con, "service_visit_raw")) {
    create_index_safe(con, "
    CREATE INDEX idx_service_visit_raw_zip
    ON service_visit_raw (source_zip_path)
    ")

    for (p in files_to_import$source_zip_path) {
      dbExecute(
        con,
        "DELETE FROM service_visit_raw WHERE source_zip_path = ?",
        params = list(p)
      )
    }

    dbWriteTable(con, "service_visit_raw", df_new, append = TRUE)
  } else {
    dbWriteTable(con, "service_visit_raw", df_new, overwrite = TRUE)
  }

  df_all_raw <- dbReadTable(con, "service_visit_raw")
  df_clean <- df_all_raw %>%
    dedupe_service_visit()

  if (dbExistsTable(con, "service_visit_clean")) {
    dbExecute(con, "TRUNCATE TABLE service_visit_clean")
    dbWriteTable(con, "service_visit_clean", df_clean, append = TRUE)
  } else {
    dbWriteTable(con, "service_visit_clean", df_clean, overwrite = TRUE)
  }

  for (i in seq_len(nrow(files_to_import))) {
    dbExecute(
      con,
      "
      REPLACE INTO service_visit_import_log
      (source_zip_path, source_zip, file_size, file_mtime, imported_at)
      VALUES (?, ?, ?, ?, NOW())
      ",
      params = list(
        files_to_import$source_zip_path[i],
        files_to_import$source_zip[i],
        files_to_import$file_size[i],
        files_to_import$file_mtime[i]
      )
    )
  }

  cat("\n====================\n")
  cat("Service Visit 本次 raw 筆數：", nrow(df_new), "\n")
  cat("Service Visit clean 全量去重後筆數：", nrow(df_clean), "\n")
  cat("Service Visit Incremental ETL 總耗時：", difftime(Sys.time(), t_all, units = "secs"), "秒\n")
  cat("====================\n")

  invisible(list(
    imported_zip_count = nrow(files_to_import),
    raw_rows = nrow(df_new),
    clean_rows = nrow(df_clean)
  ))
}

zip_dir <- get_required_env("SERVICE_ARCHIVE_DIR")
run_service_visit_incremental(con, zip_dir)

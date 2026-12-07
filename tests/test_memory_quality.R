# ============================================================
# Memory-quality test (no API calls)
#
# Checks three things in story memory:
#   1. the same pinned fact under slightly different names is stored once
#   2. quarter-end dates are not kept as catalysts (filing dates are)
#   3. ranked updates without a 5-point score change are counted, and the
#      editor prompt carries the stale-lead rule
# ============================================================

suppressPackageStartupMessages({
  library(dplyr); library(purrr); library(tibble); library(stringr); library(jsonlite)
})

exprs <- parse("consumer_demand_pipeline.R", keep.source = FALSE)
for (e in exprs) {
  if (!is.call(e) || !identical(e[[1]], as.name("<-"))) next
  lhs <- e[[2]]; rhs <- e[[3]]
  is_fun <- is.call(rhs) && identical(rhs[[1]], as.name("function"))
  is_setting <- is.name(lhs) && grepl("^[A-Z][A-Z0-9_]*$", as.character(lhs)) &&
    (is.atomic(rhs) || (is.call(rhs) && identical(rhs[[1]], as.name("c"))))
  if (is_fun || is_setting) eval(e, envir = globalenv())
}

check <- function(label, ok) {
  cat(if (isTRUE(ok)) "PASS " else "FAIL ", label, "\n", sep = "")
  if (!isTRUE(ok)) failures <<- failures + 1L
}
failures <- 0L

# ---- 1. Pinned facts --------------------------------------------------
old <- list(
  list(fact = "Schylling term debt outstanding and terms (GAIN 10‑Q)", value = "$16.981M, SOFR+11.0%", verified_in = "2026-W47"),
  list(fact = "Schylling term debt outstanding and terms", value = "$16.981M; SOFR+11.0%", verified_in = "2026-W48"),
  list(fact = "GAIN ending investment portfolio at fair value", value = "$1,430.865M")
)
new <- list(list(fact = "Schylling term debt outstanding and terms (GAIN 10-Q)", value = "$17.5M", verified_in = "2026-W49"))
merged <- merge_pinned_facts(old, new)
cat("\nMerged pinned facts:\n", format_pinned_facts(merged), "\n\n", sep = "")
check("duplicate names collapse to one fact", length(merged) == 2)
check("newest value wins", merged[[1]]$value == "$17.5M")
check("different facts are kept", any(vapply(merged, function(f) grepl("portfolio", f$fact), logical(1))))

# ---- 2. Catalysts -----------------------------------------------------
check("quarter end is not a catalyst", is_period_end_catalyst("GAIN quarter end (valuation update)"))
check("fiscal year end is not a catalyst", is_period_end_catalyst("Fiscal year end"))
check("10-Q filing for a quarter end IS a catalyst",
      !is_period_end_catalyst("GAIN 10-Q for quarter ended Dec 31, 2026 (expected)"))
check("results release IS a catalyst", !is_period_end_catalyst("Q4 results release"))
check("a launch IS a catalyst", !is_period_end_catalyst("ACOTAR book 7 publication"))

cats <- merge_catalysts(
  list(list(event = "GAIN quarter end (valuation update)", date = "2026-12-31", beneficiaries = "GAIN")),
  list(
    list(event = "Quarter end", date = "2027-03-31", beneficiaries = "GAIN"),
    list(event = "GAIN 10-Q for quarter ended Dec 31, 2026 (expected)", date = "2027-02-03", beneficiaries = "GAIN")
  ),
  issue_date = as.Date("2026-12-06")
)
cat("Merged catalysts:\n", format_catalysts(cats, as.Date("2026-12-06")), "\n\n", sep = "")
check("old quarter-end catalyst removed, new one ignored, filing kept",
      length(cats) == 1 && cats[[1]]$date == "2027-02-03")

# ---- 3. Stale leads -----------------------------------------------------
memory <- list(list(story_key = "needoh", title = "NeeDoh", times_reported = 7L,
                    last_status = "update", last_score = 59, ranked_weeks_unchanged = 3L,
                    pinned_facts = list(), catalysts = list()))
upd <- function(status, score) list(stories = list(list(story_key = "needoh", title = "NeeDoh",
                                                         status = status, score = score, priority = "YELLOW")))
m1 <- update_story_memory(memory, upd("update", 60), "2026-W49", as.Date("2026-12-06"))
check("small score change adds a week", m1[[1]]$ranked_weeks_unchanged == 4L)
m2 <- update_story_memory(m1, upd("update", 66), "2026-W50", as.Date("2026-12-13"))
check("5-point score change resets the count", m2[[1]]$ranked_weeks_unchanged == 0L)
m3 <- update_story_memory(m1, upd("still_watching", 60), "2026-W50", as.Date("2026-12-13"))
check("a still-watching week keeps the count", m3[[1]]$ranked_weeks_unchanged == 4L)
m5 <- update_story_memory(m3, upd("update", 61), "2026-W51", as.Date("2026-12-20"))
check("ranking again after sitting out adds to the count", m5[[1]]$ranked_weeks_unchanged == 5L)
m4 <- update_story_memory(m1, upd("monitoring", 60), "2026-W50", as.Date("2026-12-13"))
check("monitoring keeps the count", m4[[1]]$ranked_weeks_unchanged == 4L)

story_text <- format_memory_story(m1[[1]])
cat("Memory as the editor sees it:\n", story_text, "\n\n", sep = "")
check("editor sees the count", grepl("without a 5-point score change: 4", story_text, fixed = TRUE))

src <- paste(readLines("consumer_demand_pipeline.R", warn = FALSE, encoding = "UTF-8"), collapse = "\n")
check("editor prompt has the stale-lead rule", grepl("8. Stale leads", src, fixed = TRUE))
check("editor prompt has the demand-evidence rule", grepl("A retailer promotion, doorbuster", src, fixed = TRUE))
check("catalyst rule forbids period-end dates", grepl("never a quarter-end or other period-end date", src, fixed = TRUE))

# ---- Catalyst duplicates worded differently ----------------------------
dup <- merge_catalysts(
  list(
    list(event = "ACOTAR book 7 publication", date = "2027-01-12", beneficiaries = "BMY.L"),
    list(event = "GAIN 10-Q for quarter ended Dec 31, 2026 (expected; last year's was filed Feb 3, 2026)", date = "2027-02-03", beneficiaries = "GAIN")
  ),
  list(
    list(event = "ACOTAR #7 publication", date = "2027-01-12", beneficiaries = "BMY.L"),
    list(event = "GAIN 10-Q for quarter ended Dec 31, 2026 (expected)", date = "2027-02-03", beneficiaries = "GAIN (BDC)"),
    list(event = "Sony FY26 Q3 results", date = "2027-02-03", beneficiaries = "SONY"),
    list(event = "Other title publication", date = "2027-01-12", beneficiaries = "PRH and others")
  ),
  issue_date = as.Date("2026-12-13")
)
cat("Deduplicated catalysts:\n", format_catalysts(dup, as.Date("2026-12-13")), "\n\n", sep = "")
check("same date + same ticker = one catalyst", length(dup) == 4)
check("newer wording replaces older", any(vapply(dup, function(c) c$event == "ACOTAR #7 publication", logical(1))))
check("same date, different company kept separate",
      any(vapply(dup, function(c) c$event == "Sony FY26 Q3 results", logical(1))))
check("tickers parsed", identical(sort(catalyst_tickers(list(beneficiaries = "TTWO; SONY (operating); AMD"))), c("AMD", "SONY", "TTWO")))

# ---- Snapshot box -------------------------------------------------------
quiet <- build_investment_snapshot(readLines("research/2026-W49.qmd", warn = FALSE, encoding = "UTF-8"))
cat("W49 snapshot:\n", paste(quiet, collapse = "\n"), "\n\n", sep = "")
check("quiet week shows NO LEAD STORY", any(grepl("NO LEAD STORY", quiet, fixed = TRUE)))
check("quiet week shows no score badge", !any(grepl("/100", quiet, fixed = TRUE)))
ranked <- build_investment_snapshot(readLines("research/2026-W48.qmd", warn = FALSE, encoding = "UTF-8"))
check("ranked week keeps the full box", any(grepl("YELLOW", ranked, fixed = TRUE)) && any(grepl("59/100", ranked, fixed = TRUE)))

check("prompt: one story per product", grepl("One product or franchise = one story", src, fixed = TRUE))
check("prompt: no internal jargon in the briefing", grepl("never mention internal rules or machinery", src, fixed = TRUE))

# ---- Live memory file -----------------------------------------------------
live <- fromJSON("story_memory.json", simplifyVector = FALSE)$stories
for (s in live) {
  keys <- vapply(s$pinned_facts %||% list(), pinned_fact_key, character(1))
  check(paste0(s$story_key, ": no duplicate pinned facts"), !any(duplicated(keys)))
  check(paste0(s$story_key, ": no duplicate catalysts"),
        length(merge_catalysts(list(), s$catalysts %||% list(), as.Date("2026-12-13"))) == length(s$catalysts %||% list()))
  check(paste0(s$story_key, ": no period-end catalysts"),
        !any(vapply(s$catalysts %||% list(), function(c) is_period_end_catalyst(c$event), logical(1))))
}

cat("\n", if (failures == 0) "ALL CHECKS PASSED" else paste(failures, "CHECK(S) FAILED"), "\n", sep = "")
if (failures > 0) quit(status = 1)

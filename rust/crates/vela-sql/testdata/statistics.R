# Writes statistics.json, the reference for src/stats.rs, from R's own functions.
# Needs R with the packages survival, survey and jsonlite:
#   Rscript statistics.R > statistics.json
suppressMessages({
  library(survival)
  library(survey)
  library(jsonlite)
})
set.seed(20261223)

interval <- function(estimate, bounds, se, df = NULL) {
  out <- list(estimate = unname(estimate), lo = bounds[[1]], hi = bounds[[2]], se = unname(se))
  if (!is.null(df)) out$df <- unname(df)
  out
}
from_t <- function(t, estimate) interval(estimate, t$conf.int, t$stderr, t$parameter)

# Clusters of unequal size, with an effect of the cluster and of the arm.
sizes <- c(1, 2, 3, 5, 8, 13, 2, 1, 4, 6, 7, 3)
rows <- data.frame(cluster = rep(paste0("s", seq_along(sizes)), sizes))
rows$b <- as.integer(factor(rows$cluster, levels = unique(rows$cluster))) %% 2
effect <- rnorm(length(sizes))[match(rows$cluster, unique(rows$cluster))]
rows$den <- rpois(nrow(rows), 6) + 1
rows$y <- round(10 + effect + 0.7 * rows$b + rnorm(nrow(rows)), 6)

means <- aggregate(y ~ cluster + b, rows, mean)
mean_90 <- t.test(means$y, conf.level = 0.90)
diff <- t.test(means$y[means$b == 1], means$y[means$b == 0])
design <- svydesign(ids = ~cluster, weights = ~1, data = rows)
ratio <- svyratio(~y, ~den, design)

# Tasks that both arms tried a few times.
pairs <- expand.grid(try = 1:3, b = 0:1, task = paste0("t", 1:9))
pairs$y <- rbinom(nrow(pairs), 1, 0.35 + 0.3 * pairs$b)
task <- aggregate(y ~ task + b, pairs, mean)
paired <- t.test(task$y[task$b == 1], task$y[task$b == 0], paired = TRUE)

# Runs that end in one way (1), in another way (2), or still go on (0).
runs <- data.frame(cluster = paste0("s", sample(1:15, 80, replace = TRUE)))
runs$step <- sample(1:12, 80, replace = TRUE)
runs$ended <- sample(0:2, 80, replace = TRUE, prob = c(0.25, 0.45, 0.3))
state <- factor(runs$ended, 0:2, c("running", "this", "other"))
by_cluster <- survfit(Surv(step, state) ~ 1, data = runs, conf.type = "log-log", cluster = cluster)
by_run <- survfit(Surv(step, state) ~ 1, data = runs, conf.type = "log-log")
incidence <- function(at, fit) {
  s <- summary(fit, times = at)
  this <- which(s$states == "this")
  c(list(at = at), interval(s$pstate[, this], c(s$lower[, this], s$upper[, this]), s$std.err[, this]))
}

quantiles <- expand.grid(p = c(0.75, 0.9, 0.95, 0.975, 0.995, 0.9995), df = c(1, 2, 3.7, 10, 41.5, 1000))
quantiles$t <- qt(quantiles$p, quantiles$df)

cat(toJSON(list(
  r = R.version.string,
  survival = as.character(packageVersion("survival")),
  survey = as.character(packageVersion("survey")),
  quantiles = list(t = quantiles, normal = data.frame(p = unique(quantiles$p), z = qnorm(unique(quantiles$p)))),
  rows = rows,
  mean_ci_90 = from_t(mean_90, mean_90$estimate),
  diff_ci = from_t(diff, diff$estimate[1] - diff$estimate[2]),
  ratio_ci = interval(coef(ratio), confint(ratio, df = degf(design)), SE(ratio)[1], degf(design)),
  pairs = pairs[c("task", "b", "y")],
  paired_diff_ci = from_t(paired, paired$estimate),
  runs = runs,
  cuminc_ci = lapply(c(1, 4, 8, 12), incidence, fit = by_cluster),
  cuminc_ci_each_run = lapply(c(1, 4, 8, 12), incidence, fit = by_run)
), auto_unbox = TRUE, digits = NA), "\n", sep = "")

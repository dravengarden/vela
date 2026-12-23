//! Quantiles of the normal and Student t distributions.

/// `ln(gamma(x))` for `x > 0` (Lanczos, g = 7, n = 9).
fn ln_gamma(x: f64) -> f64 {
    const C: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    if x < 0.5 {
        let pi = std::f64::consts::PI;
        return (pi / (pi * x).sin()).ln() - ln_gamma(1.0 - x);
    }
    let x = x - 1.0;
    let sum = C[1..]
        .iter()
        .enumerate()
        .fold(C[0], |sum, (i, c)| sum + c / (x + i as f64 + 1.0));
    let t = x + 7.5;
    0.5 * std::f64::consts::TAU.ln() + (x + 0.5) * t.ln() - t + sum.ln()
}

/// The regularised incomplete beta function `I_x(a, b)`; `y` is `1 - x`.
#[allow(clippy::many_single_char_names)] // the names of the formula
fn beta(x: f64, y: f64, a: f64, b: f64) -> f64 {
    if x <= 0.0 {
        return 0.0;
    }
    if y <= 0.0 {
        return 1.0;
    }
    if x > (a + 1.0) / (a + b + 2.0) {
        return 1.0 - beta(y, x, b, a);
    }
    let front = (ln_gamma(a + b) - ln_gamma(a) - ln_gamma(b) + a * x.ln() + b * y.ln()).exp() / a;
    // Lentz's method for the continued fraction.
    let floor = |v: f64| if v.abs() < 1e-300 { 1e-300 } else { v };
    let mut c = 1.0;
    let mut d = 1.0 / floor(1.0 - (a + b) * x / (a + 1.0));
    let mut fraction = d;
    for m in 1..10_000 {
        let m = f64::from(m);
        let even = m * (b - m) * x / ((a + 2.0 * m - 1.0) * (a + 2.0 * m));
        d = 1.0 / floor(1.0 + even * d);
        c = floor(1.0 + even / c);
        fraction *= d * c;
        let odd = -(a + m) * (a + b + m) * x / ((a + 2.0 * m) * (a + 2.0 * m + 1.0));
        d = 1.0 / floor(1.0 + odd * d);
        c = floor(1.0 + odd / c);
        let delta = d * c;
        fraction *= delta;
        if (delta - 1.0).abs() < 1e-15 {
            break;
        }
    }
    front * fraction
}

/// The chance of a value above `t >= 0`.
fn t_tail(t: f64, df: f64) -> f64 {
    let square = t * t;
    0.5 * beta(df / (df + square), square / (df + square), df / 2.0, 0.5)
}

/// The chance of a value above `z >= 0`.
fn normal_tail(z: f64) -> f64 {
    let (mut term, mut sum, mut n) = (z, z, 1.0);
    while term > sum * 1e-17 {
        n += 2.0;
        term *= z * z / n;
        sum += term;
    }
    0.5 - sum * (-0.5 * z * z).exp() / std::f64::consts::TAU.sqrt()
}

/// The value with `tail(value) = 1 - p`, for `0.5 < p < 1` and a falling `tail`.
fn invert(p: f64, tail: impl Fn(f64) -> f64) -> f64 {
    let target = 1.0 - p;
    let (mut lo, mut hi) = (0.0, 1.0);
    while tail(hi) > target && hi < 1e30 {
        lo = hi;
        hi *= 2.0;
    }
    for _ in 0..200 {
        let mid = f64::midpoint(lo, hi);
        if mid <= lo || mid >= hi {
            break;
        }
        if tail(mid) > target {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    f64::midpoint(lo, hi)
}

/// The quantile `p` of Student's t distribution, for `0.5 < p < 1`.
pub(super) fn t_quantile(p: f64, df: f64) -> f64 {
    invert(p, |t| t_tail(t, df))
}

/// The quantile `p` of the normal distribution, for `0.5 < p < 1`.
pub(super) fn normal_quantile(p: f64) -> f64 {
    // The tail loses all digits beyond 8 deviations.
    invert(p.min(1.0 - 1e-14), normal_tail)
}

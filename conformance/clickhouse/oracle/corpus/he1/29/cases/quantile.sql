SELECT project, quantile(f), quantile(0.9)(i), median(n), quantiles(0.1, 0.5, 0.99)(f32) FROM t29 GROUP BY project ORDER BY project

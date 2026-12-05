SELECT quantile(f), quantiles(0.5)(f), quantileExact(i), uniq(profile), uniqExact(profile) FROM t29 WHERE id > 100000

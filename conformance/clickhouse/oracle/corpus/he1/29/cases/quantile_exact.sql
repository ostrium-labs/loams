SELECT round(quantileExact(0.5)(f), 4), quantileExact(0.9)(i), quantilesExact(0.1, 0.5)(n), quantileExact(day), medianExact(d) FROM t29

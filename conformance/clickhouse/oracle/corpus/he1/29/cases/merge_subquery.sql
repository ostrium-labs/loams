SELECT uniqMerge(s), sumMerge(m), quantilesMerge(0.5)(q) FROM (SELECT project, uniqState(profile) AS s, sumState(i) AS m, quantilesState(0.5)(f) AS q FROM t29 GROUP BY project)

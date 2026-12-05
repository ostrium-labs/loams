SELECT project, sumMap(usage_details), sumMap(cost_details), maxMap(metadata), groupUniqArrayArray(tags), groupUniqArrayArrayIf(tags, notEmpty(tags)) FROM t29 GROUP BY project ORDER BY project

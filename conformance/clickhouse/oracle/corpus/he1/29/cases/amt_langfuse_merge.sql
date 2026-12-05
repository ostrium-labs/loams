SELECT project, sumMapMerge(usage), sumMapMerge(cost), maxMapMerge(meta), arraySort(groupUniqArrayArrayMerge(tags)) FROM t29_amt GROUP BY project ORDER BY project

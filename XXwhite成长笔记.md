# 小根堆实现TopK问题-PriorityQueue：

	public static void main(String[] args) {
		int[] arr = { 1, 5, 6, 4, 2, 3, 9, 8, 7 };

		PriorityQueue<Integer> priorityQueue = new PriorityQueue<Integer>(3);
		for (int i = 0; i < arr.length; i++) {
			if (priorityQueue.size() < 3) {
				priorityQueue.offer(arr[i]);
			} else if (priorityQueue.peek() < arr[i]) {
				priorityQueue.poll();
				priorityQueue.offer(arr[i]);
			}
		}
		System.out.println(Arrays.toString(priorityQueue.toArray()));
	}

# SparkSql TopN案例：

      df.createOrReplaceTempView("temp_date_province_adv_count")
      val sql =
        """
           SELECT
                 date,province,advid,count
           FROM
           (
           SELECT
                 date,province,advid,count,
                 ROW_NUMBER() OVER(PARTITION BY provnice order by count desc) rank
           FROM
                 temp_date_province_adv_count
             ) tmp
           WHERE tmp.rank <= 10

        """
      val top10 = spark.sql(sql)
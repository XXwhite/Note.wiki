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

# SparkStreaming 窗口函数ReduceByKeyAndWindow的使用：

   def realCountAdvClickByWindow(filterDStream: DStream[String]): Unit ={
    filterDStream.map( log =>{
      val fields = log.split(",")
     val y_day_hour_min = DateUtils.formatTimeMinute(new Date( fields(0).toLong))
      val advid = fields(4).toLong
      (y_day_hour_min+"_"+advid,1L)
    }).reduceByKeyAndWindow((a:Long,b:Long) => a+b,Minutes(60),Seconds(20))//每隔20秒统计最近一小时内的数据情况
      .foreachRDD( rdd =>{
        //获取数据库链接
        rdd.foreachPartition( partition =>{
         partition.foreach( record =>{
           /////持久化到数据库即可
         })
        })
      })
  }

# SparkStreaming 中updateStateByKey的使用：
    /**
      * 实时统计每天各省各城市广告的点击次数
      */
    val resultDStream: DStream[(String, Long)] = date_province_city_advid_1.updateStateByKey(updateFunc)

    def updateFunc(values:Seq[Long], status: Option[Long]):Option[Long]={
      val currentCount = values.sum
      val lastCount = status.getOrElse(0)
      Some(currentCount+lastCount)
    }

# GroupByKey和ReduceByKey的区别：
![ReduceByKey](https://raw.githubusercontent.com/jacksu/utils4s/master/spark-knowledge/images/reduceByKey.png)

![GroupByKey](https://raw.githubusercontent.com/jacksu/utils4s/master/spark-knowledge/images/groupByKey.png)

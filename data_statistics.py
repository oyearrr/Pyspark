from pyspark import *
import os
os.environ['PYSPARK_PYTHON'] = "/usr/bin/python3"

conf = SparkConf().setMaster("local[*]").setAppName("111111")
sc = SparkContext(conf = conf)

data_rdd = sc.textFile("/Users/skyler/Desktop/Python_Rote/data/data_statistics.txt")
s = data_rdd.flatMap(lambda x:x.split(" "))
s2 = s.map(lambda X:(X,1))
result = s2.reduceByKey(lambda a,b:a+b)
print(result.collect())
print("-----------------------")
#用sortBy算子进行指定规则排序
#第一个参数是一个函数，第一个参数是选择升序或降序，第三个参数是用多少个分区进行排序
result_new = result.sortBy(lambda x:x[1],ascending=True,numPartitions=1)
print(result_new.collect())
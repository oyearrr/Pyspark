"""需求，复制以上内容到文件中，使用Spark读取文件进行计算：
•各个城市销售额排名，从大到小
•一共有几种商品在售卖
• 北京市有哪些商品类别在售卖"""
from pyspark import *
import os
import json
os.environ['PYSPARK_PYTHON'] = "/usr/bin/python3"
conf = SparkConf().setMaster("local[*]").setAppName("ssss")
sc = SparkContext(conf=conf)

data_old = sc.textFile("/Users/skyler/Desktop/Python_Rote/data/data2.txt") #得到['内容']
data = data_old.distinct() #去重
json_data = data.flatMap(lambda x:x.split("|"))
dict_data = json_data.map(lambda x:json.loads(x))
tuple_data = dict_data.map(lambda x:(x['areaName'],int(x['money'])))
data1 = tuple_data.reduceByKey(lambda a,b:a+b)
rdd_data1 = data1.sortBy(lambda x:x[1],ascending=False,numPartitions=1)
print(rdd_data1.collect())
print("------------------------------")

data2 = dict_data.map(lambda x:x['category'])
rdd_data2 = data2.distinct()
print(rdd_data2.collect())
print("------------------")
data3 = dict_data.filter(lambda x:x['areaName']=='北京')
print("北京售卖商品:")
rdd_data3 = data3.map(lambda x:x['category']).distinct()
print(rdd_data3.collect())





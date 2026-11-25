# 怎麼把工作「非同步地丟出去」給其他人（Worker）做。

###from (最頂層資料夾名稱).(模組.py) import(函式名) 
from crawler.tasks import crawler


#它只是扮演「郵差」的角色，把「我要執行 crawler，for迴圈這件事情打包成一則訊息，丟進RabbitMQ訊息佇列裡面。等worker拿去執行
#丟完就跑 不會等他執行

#如果不用 .delay() 會怎樣？
#程式會卡在第一圈，等第一個爬蟲抓完資料、回傳結果後，才會執行第二圈。分散式的意義就沒了
#當你只是想簡單丟任務時，用 .delay() 很方便；但以後如果要指定特定的優先權、或是塞到不同的任務佇列（Queue）時，
# 就會需要改用完整的 apply_async。

# crawler.delay(x=0) 等同於寫完整的 crawler.apply_async(kwargs={"x": 0})
# 如果改成 crawler(x=0) 則會在本地「同步」執行, 失去分散式的意義

# msg='task1'
# crawler.delay(x=0)
# print(msg)

for i in range(99):
    print(f"sent task{i} to broker")
    crawler.delay(x=f"task{i}")

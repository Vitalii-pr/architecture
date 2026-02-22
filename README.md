In this repo we have 3 different services where we have routes in `facade_service` \
`POST`  `/`  - used to add amount to user account\
`GET`  `/user/{user_id}` - used to get user current balance and all transactions \
`GET`  `/accounts` - used to get all users and their balances

![image](docs/update_balance.png)

I make multiple requests for updating balance and now we can see transactions and current balance for user

![image](docs/user_balance.png)
-

Here i displayed all user balances 
![image](docs/all_balances.png)


Also make test for productivity for facede service and here i done only for 100 requests (not 10_000), as it takes a lot time (approx. 40 mins) 

*PS: script was written with help of AI*

![image](docs/tests.png)
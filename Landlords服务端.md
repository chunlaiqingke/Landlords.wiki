服务端是使用netty框架来进行提供服务的

netty的基本原理不做太多介绍，请参考 \
[Netty原理架构解析](https://juejin.cn/post/6844903704668160008) \
[Netty入门初体验](https://juejin.cn/post/6844903682425749517) 

启动入口：
```java
public class SimpleServer {

	public static void main(String[] args) throws InterruptedException {
		if (args != null && args.length > 1) {
			if (args[0].equalsIgnoreCase("-p") || args[0].equalsIgnoreCase("-port")) {
				ServerContains.port = Integer.parseInt(args[1]);
			}
		}
//创建线程
		new Thread(() -> {
			try {
//使用Protobuf序列化方式进行通信
				new ProtobufProxy().start(ServerContains.port);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}).start();
		new WebsocketProxy().start(ServerContains.port + 1);

	}
}
```

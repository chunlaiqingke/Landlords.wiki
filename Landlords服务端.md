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
![image](https://github.com/user-attachments/assets/d5fd9da8-3f8d-479e-baa4-47663ec58b1f)

netty框架的启动
```java
public class ProtobufProxy implements Proxy{
    @Override
    public void start(int port) throws InterruptedException {

//EventLoopGroup可以理解成netty线程池模型, EventLoop是线程模型
//parentGroup进行io操作，chaildGroup进行业务处理
        EventLoopGroup parentGroup = Epoll.isAvailable() ? new EpollEventLoopGroup() : new NioEventLoopGroup();
        EventLoopGroup childGroup = Epoll.isAvailable() ? new EpollEventLoopGroup() : new NioEventLoopGroup();
        try {
//ServerBootStrap是将parent和child组装一起，配合使用
            ServerBootstrap bootstrap = new ServerBootstrap()
                    .group(parentGroup, childGroup)
                    .channel(Epoll.isAvailable() ? EpollServerSocketChannel.class : NioServerSocketChannel.class)
                    .localAddress(new InetSocketAddress(port))
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) throws Exception {
//pipeline是业务逻辑处理的前置操作，
//包括二进制流的解析，拆包和装包，协议的解析，解析之后就是业务的请求和响应的对象或者数据
//ProtobufTransferHandler就是请求流入时的最后一步，拿到请求数据，也是响应的第一步，pipeline请求进来是顺序的，响应出去是逆序的
//ProtobufTransferHandler也是业务逻辑的入口
                            ch.pipeline()
                                .addLast(new IdleStateHandler(60 * 30, 0, 0, TimeUnit.SECONDS))
                                .addLast(new ProtobufVarint32FrameDecoder())
                                .addLast(new ProtobufDecoder(ServerTransferData.ServerTransferDataProtoc.getDefaultInstance()))
                                .addLast(new ProtobufVarint32LengthFieldPrepender())
                                .addLast(new ProtobufEncoder())
                                .addLast(new SecondProtobufCodec())
                                .addLast(new ProtobufTransferHandler());
                        }
                    });

            ChannelFuture f = bootstrap .bind().sync();

            SimplePrinter.serverLog("The protobuf server was successfully started on port " + port);
            //Init robot.
            RobotDecisionMakers.init();

            ServerContains.THREAD_EXCUTER.execute(() -> {
                Timer timer=new Timer();
                timer.schedule(new RoomClearTask(), 0L, 3000L);
            });
            f.channel().closeFuture().sync();
        } finally {
            parentGroup.shutdownGracefully();
            childGroup.shutdownGracefully();
        }

    }
}

```

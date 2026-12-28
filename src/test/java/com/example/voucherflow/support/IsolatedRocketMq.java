package com.example.voucherflow.support;

import com.example.voucherflow.infrastructure.RocketMqRuntime;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;

/** 为每次实验创建独立的消息代理存储与消费进度，隔离不同测试的状态。 */
public final class IsolatedRocketMq implements AutoCloseable {
    public static final String FLUSH_DISK_TYPE = "SYNC_FLUSH";
    private final Network network = Network.newNetwork();
    private final GenericContainer<?> namesrv;
    private final GenericContainer<?> broker;
    private final int port;

    public IsolatedRocketMq() {
        this(false);
    }

    public IsolatedRocketMq(boolean bridgePeers) {
        try (var socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        } catch (java.io.IOException ex) {
            throw new IllegalStateException(ex);
        }
        namesrv =
                new GenericContainer<>("apache/rocketmq:5.3.2")
                        .withNetwork(network)
                        .withNetworkAliases("namesrv")
                        .withEnv("JAVA_OPT_EXT", "-Xms128m -Xmx128m -Xmn64m")
                        .withCommand("sh", "mqnamesrv")
                        .waitingFor(Wait.forLogMessage(".*Name Server boot success.*\\n", 1));
        String config =
                "brokerClusterName=VoucherFlowTest\nbrokerName=voucherflow-test\nbrokerId=0\n"
                        // The embedded proxy returns the broker's advertised host in its gRPC
                        // routes.
                        // Bridge clients must be able to dial that host after the initial request
                        // via the alias.
                        + (bridgePeers ? "" : "brokerIP1=127.0.0.1\n")
                        + "brokerRole=ASYNC_MASTER\nflushDiskType="
                        + FLUSH_DISK_TYPE
                        + "\nautoCreateTopicEnable=false\nautoCreateSubscriptionGroup=false\nuseServerSideResetOffset=true\n";
        broker =
                new GenericContainer<>("apache/rocketmq:5.3.2")
                        .withNetwork(network)
                        .withNetworkAliases("claim-broker")
                        .withExposedPorts(port)
                        .withEnv("JAVA_OPT_EXT", "-Xms384m -Xmx384m -Xmn128m")
                        .withCopyToContainer(
                                Transferable.of(config.getBytes(StandardCharsets.UTF_8), 0644),
                                "/home/rocketmq/test-broker.conf")
                        .withCopyToContainer(
                                Transferable.of(
                                        ("{\"grpcServerPort\":"
                                                        + port
                                                        + ",\"rocketMQClusterName\":\"VoucherFlowTest\"}")
                                                .getBytes(StandardCharsets.UTF_8),
                                        0644),
                                "/home/rocketmq/test-proxy.json")
                        .withCreateContainerCmdModifier(
                                cmd ->
                                        cmd.getHostConfig()
                                                .withPortBindings(
                                                        new PortBinding(
                                                                Ports.Binding.bindIpAndPort(
                                                                        "127.0.0.1", port),
                                                                new ExposedPort(port))))
                        .withCommand(
                                "sh",
                                "mqbroker",
                                "--enable-proxy",
                                "-n",
                                "namesrv:9876",
                                "-c",
                                "/home/rocketmq/test-broker.conf",
                                "-pc",
                                "/home/rocketmq/test-proxy.json")
                        .waitingFor(
                                Wait.forLogMessage(".*rocketmq-proxy startup successfully.*\\n", 1)
                                        .withStartupTimeout(Duration.ofSeconds(60)));
    }

    public void start() {
        startWithTopics(RocketMqRuntime.TOPIC);
    }

    public void startWithTopics(String... topics) {
        try {
            namesrv.start();
            broker.start();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (!admin("clusterList", "-n", "namesrv:9876").contains("voucherflow-test")) {
                if (System.nanoTime() >= deadline) {
                    throw new IllegalStateException("Broker did not register with NameServer");
                }
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(ex);
                }
            }
            for (String topic : topics) {
                admin(
                        "updateTopic",
                        "-n",
                        "namesrv:9876",
                        "-b",
                        "127.0.0.1:10911",
                        "-t",
                        topic,
                        "-a",
                        "+message.type=NORMAL");
            }
            initializeGroup(RocketMqRuntime.TOPIC, RocketMqRuntime.GROUP, topics);
            initializeGroup(
                    RocketMqRuntime.UNIT_POOL_TOPIC, RocketMqRuntime.UNIT_POOL_GROUP, topics);
        } catch (RuntimeException ex) {
            close();
            throw ex;
        }
    }

    private void initializeGroup(String topic, String group, String[] topics) {
        if (!java.util.Arrays.asList(topics).contains(topic)) return;
        admin(
                "updateSubGroup",
                "-n",
                "namesrv:9876",
                "-b",
                "127.0.0.1:10911",
                "-g",
                group,
                "-m",
                "true",
                "-r",
                "2");
        String offsets =
                admin(
                        "resetOffsetByTime",
                        "-n",
                        "namesrv:9876",
                        "-t",
                        topic,
                        "-g",
                        group,
                        "-s",
                        "0");
        if (!offsets.contains("voucherflow-test")) {
            throw new IllegalStateException("Claim offsets were not initialized for " + topic);
        }
    }

    public String admin(String... args) {
        var command = new String[args.length + 2];
        command[0] = "sh";
        command[1] = "mqadmin";
        System.arraycopy(args, 0, command, 2, args.length);
        try {
            var result = broker.execInContainer(command);
            if (result.getExitCode() != 0 || result.getStderr().contains("Exception")) {
                throw new IllegalStateException(
                        "Broker administration failed: " + result.getStderr());
            }
            return result.getStdout();
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    public String endpoint() {
        return "127.0.0.1:" + port;
    }

    public String bridgeEndpoint() {
        return "claim-broker:" + port;
    }

    public Network network() {
        return network;
    }

    /** 测试库已由 Spring 启动。临时将其接入本轮专用网络，在归还容器前撤下。 */
    public AutoCloseable attachPeerService(GenericContainer<?> service, String alias) {
        var docker = service.getDockerClient();
        String networkId = network.getId();
        String containerId = service.getContainerId();
        docker.connectToNetworkCmd()
                .withNetworkId(networkId)
                .withContainerId(containerId)
                .withContainerNetwork(
                        new com.github.dockerjava.api.model.ContainerNetwork().withAliases(alias))
                .exec();
        return () ->
                docker.disconnectFromNetworkCmd()
                        .withNetworkId(networkId)
                        .withContainerId(containerId)
                        .exec();
    }

    public void pauseBroker() {
        broker.getDockerClient().pauseContainerCmd(broker.getContainerId()).exec();
    }

    public void resumeBroker() {
        broker.getDockerClient().unpauseContainerCmd(broker.getContainerId()).exec();
    }

    @Override
    public void close() {
        broker.close();
        namesrv.close();
        network.close();
    }
}

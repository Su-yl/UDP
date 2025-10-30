import lombok.AllArgsConstructor;
import lombok.Getter; // 导入 Getter 注解
import org.json.JSONArray;
import org.json.JSONObject;

import java.util.ArrayList;
import java.util.List;

/**
 * 配置类：用于解析和存储从 JSON 文件加载的转发规则
 */
@Getter // 为 Config 类自动生成所有字段的 Getter 方法
public class Config {

    // 存储所有转发规则的列表
    private final List<RelayRule> relayRules;

    // 构造函数：接收解析好的规则列表
    public Config(List<RelayRule> relayRules) {
        this.relayRules = relayRules;
    }

    // Lombok 的 @Getter 已经生成了 getRelayRules()

    /**
     * 内部类：表示单个转发规则的配置项
     * 使用 Lombok 注解自动生成构造函数和 Getter 方法
     */
    @AllArgsConstructor // 生成一个包含所有字段的构造函数
    @Getter // 生成所有字段的 Getter 方法
    public static class RelayRule {
        // 源数据类型：可以是 "unicast" (点播), "multicast" (主播/组播), "broadcast" (广播)
        private final String sourceType;
        // 源端口：程序监听接收数据的端口号
        private final int sourcePort;
        // 组播组地址：当 sourceType 为 "multicast" 时，需要指定要加入的组播组
        private final String multicastGroup;
        // 源网络接口名称：指定接收数据时绑定的网卡名称（例如 eth0）
        private final String sourceNetworkInterface;
        // 源绑定地址：指定接收广播时绑定的本地 IP 地址（例如 192.168.1.100）
        private final String sourceBindAddress;
        // 转发数据类型：可以是 "unicast", "multicast", "broadcast"
        private final String forwardType;
        // 转发目标地址：数据转发到的目标 IP 地址
        private final String forwardAddress;
        // 转发目标端口：数据转发到的目标端口号
        private final int forwardPort;
        // 转发组播组地址：当 forwardType 为 "multicast" 时，指定发送到的组播组
        private final String forwardMulticastGroup;
        // 转发网络接口名称：指定发送数据时使用的网卡名称（例如 eth1）
        private final String forwardNetworkInterface;

        // Lombok 的 @Getter 已经生成了所有字段的 Getter 方法
        // 例如：public String getSourceType() { return this.sourceType; }
        // 以及 getSourcePort(), getMulticastGroup(), ... 等等
    }

    /**
     * 从 JSON 对象解析配置
     * @param json 包含配置信息的 JSON 对象
     * @return 解析后的 Config 对象
     */
    public static Config fromJson(JSONObject json) {
        // 获取配置文件中的 "relay_rules" 数组
        JSONArray rulesArray = json.getJSONArray("relay_rules");
        List<RelayRule> rules = new ArrayList<>();
        // 遍历数组中的每个规则对象
        for (int i = 0; i < rulesArray.length(); i++) {
            JSONObject ruleJson = rulesArray.getJSONObject(i);
            // 从 JSON 对象中提取各个字段，并创建 RelayRule 对象
            // Lombok 生成的 @AllArgsConstructor 使得这个构造函数调用非常简洁
            RelayRule rule = new RelayRule(
                    ruleJson.getString("source_type"),
                    ruleJson.getInt("source_port"),
                    ruleJson.optString("multicast_group", null), // optString 如果字段不存在，返回默认值 null
                    ruleJson.optString("source_network_interface", null), // 接收网卡
                    ruleJson.optString("source_bind_address", null),     // 接收广播绑定地址
                    ruleJson.getString("forward_type"),
                    ruleJson.getString("forward_address"),
                    ruleJson.getInt("forward_port"),
                    ruleJson.optString("forward_multicast_group", null),
                    ruleJson.optString("forward_network_interface", null) // 发送网卡
            );
            rules.add(rule); // 将规则添加到列表中
        }
        return new Config(rules); // 返回包含所有规则的 Config 对象
    }
}
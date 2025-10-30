import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.Enumeration;

public class ListActiveNetworkInterfaces {
    public static void main(String[] args) {
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            while (interfaces.hasMoreElements()) {
                NetworkInterface ni = interfaces.nextElement();
                if (ni.isUp()) { // 只打印状态为 Up 的接口
                    System.out.printf("Name: %-20s | Display Name: %-30s%n",
                            ni.getName(), ni.getDisplayName());
                }
            }
        } catch (SocketException e) {
            e.printStackTrace();
        }
    }
}
// GeoLite2Utils.java
package com.stream.realtime.lululemon.API.func;

import com.maxmind.geoip2.DatabaseReader;
import com.maxmind.geoip2.exception.GeoIp2Exception;
import com.maxmind.geoip2.model.CityResponse;
import lombok.SneakyThrows;

import java.io.File;
import java.io.InputStream;
import java.net.InetAddress;
import java.util.concurrent.ConcurrentHashMap;

public class GeoLite2Utils {

    private static DatabaseReader databaseReader;
    private static final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();

    static {
        initDatabase();
    }

    // GeoLite2Utils.java
    @SneakyThrows
    private static void initDatabase() {
        try {
            System.out.println("=== 初始化GeoLite2数据库 ===");

            // 使用你提供的绝对路径
            String[] possiblePaths = {
                    "D:\\ider\\2301user\\steam-dba-prod\\stream-realtime\\src\\main\\resources\\GeoLite2-City.mmdb", // 你的绝对路径
                    "D:/ider/2301user/steam-dba-prod/stream-realtime/src/main/resources/GeoLite2-City.mmdb", // 反斜杠版本
                    "src/main/resources/GeoLite2-City.mmdb",
                    "GeoLite2-City.mmdb"
            };

            File databaseFile = null;
            String usedPath = "";

            // 尝试从不同路径加载
            for (String path : possiblePaths) {
                File file = new File(path);
                if (file.exists() && file.length() > 0) {
                    databaseFile = file;
                    usedPath = path;
                    System.out.println("✅ 找到数据库文件: " + path + ", 大小: " + file.length() + " 字节");
                    break;
                }
            }

            if (databaseFile == null) {
                // 尝试从类路径加载
                System.out.println("尝试从类路径加载GeoLite2数据库...");
                InputStream inputStream = GeoLite2Utils.class.getClassLoader()
                        .getResourceAsStream("GeoLite2-City.mmdb");
                if (inputStream != null && inputStream.available() > 0) {
                    System.out.println("✅ 从类路径加载GeoLite2数据库成功");
                    databaseReader = new DatabaseReader.Builder(inputStream).build();
                    return;
                } else {
                    System.err.println("❌ 未找到GeoLite2-City.mmdb数据库文件");
                    System.err.println("请检查文件是否存在: D:\\ider\\2301user\\steam-dba-prod\\stream-realtime\\src\\main\\resources\\GeoLite2-City.mmdb");
                    return;
                }
            }

            // 从文件加载
            databaseReader = new DatabaseReader.Builder(databaseFile).build();
            System.out.println("✅ GeoLite2数据库初始化成功: " + usedPath);

        } catch (Exception e) {
            System.err.println("❌ GeoLite2数据库初始化失败: " + e.getMessage());
            e.printStackTrace();
        }
    }

    // 其他方法保持不变...
    @SneakyThrows
    public static String getLocation(String ip) {
        if (ip == null || ip.isEmpty() || "unknown".equalsIgnoreCase(ip)) {
            return "未知";
        }

        // 检查内网IP
        if (isInternalIP(ip)) {
            return "内网IP";
        }

        // 检查缓存
        if (cache.containsKey(ip)) {
            return cache.get(ip);
        }

        if (databaseReader == null) {
            return "数据库未加载";
        }

        try {
            InetAddress ipAddress = InetAddress.getByName(ip);
            CityResponse response = databaseReader.city(ipAddress);

            // 获取国家代码，用于判断是否是中国
            String countryCode = response.getCountry().getIsoCode();
            boolean isChina = "CN".equals(countryCode);

            // 如果不是中国IP，直接返回"海外"
            if (!isChina) {
                cache.put(ip, "海外");
                return "海外";
            }

            // 获取省份和城市信息（优先使用中文名称）
            String province = null;
            String city = null;

            if (response.getMostSpecificSubdivision() != null) {
                if (response.getMostSpecificSubdivision().getNames().containsKey("zh-CN")) {
                    province = response.getMostSpecificSubdivision().getNames().get("zh-CN");
                } else {
                    province = response.getMostSpecificSubdivision().getName();
                }
            }

            if (response.getCity() != null) {
                if (response.getCity().getNames().containsKey("zh-CN")) {
                    city = response.getCity().getNames().get("zh-CN");
                } else {
                    city = response.getCity().getName();
                }
            }

            // 清理省份名称
            province = cleanProvinceName(province);
            city = cleanCityName(city);

            // 构建位置字符串
            String location;
            if (province != null && !province.isEmpty() && !province.equals("未知")) {
                if (city != null && !city.isEmpty() && !city.equals("未知") && !city.equals(province)) {
                    location = province + "-" + city;
                } else {
                    location = province;
                }
            } else if (city != null && !city.isEmpty() && !city.equals("未知")) {
                location = city;
            } else {
                location = "未知";
            }

            cache.put(ip, location);
            return location;

        } catch (GeoIp2Exception e) {
            // 静默处理，不打印错误日志
            cache.put(ip, "未知");
            return "未知";
        } catch (Exception e) {
            System.err.println("❌ GeoLite2查询失败: " + ip + ", 错误: " + e.getMessage());
            cache.put(ip, "未知");
            return "未知";
        }
    }

    // 其他方法保持不变...
    private static String cleanProvinceName(String province) {
        if (province == null || province.isEmpty() || province.equals("null")) {
            return "未知";
        }

        // 移除不必要的后缀
        province = province.replace("省", "")
                .replace("市", "")
                .replace("壮族自治区", "")
                .replace("回族自治区", "")
                .replace("维吾尔自治区", "")
                .replace("自治区", "")
                .replace("特别行政区", "")
                .trim();

        // 处理特殊省份
        if (province.equals("北京") || province.equals("天津") ||
                province.equals("上海") || province.equals("重庆")) {
            return province + "市";
        }

        if (province.equals("香港") || province.equals("澳门")) {
            return province + "特别行政区";
        }

        if (province.equals("新疆") || province.equals("西藏") ||
                province.equals("内蒙古") || province.equals("广西") ||
                province.equals("宁夏")) {
            return province + "自治区";
        }

        // 其他省份加"省"
        if (province.length() <= 3 && !province.contains(" ")) {
            return province + "省";
        }

        return province;
    }

    private static String cleanCityName(String city) {
        if (city == null || city.isEmpty() || city.equals("null")) {
            return "未知";
        }

        // 移除不必要的后缀
        city = city.replace("省", "")
                .replace("市", "")
                .replace("自治区", "")
                .replace("特别行政区", "")
                .trim();

        // 直辖市直接返回
        if (city.equals("北京") || city.equals("天津") ||
                city.equals("上海") || city.equals("重庆")) {
            return city + "市";
        }

        // 其他城市加"市"
        if (!city.contains(" ") && !city.matches(".*[a-zA-Z].*")) {
            return city + "市";
        }

        return city;
    }

    private static boolean isInternalIP(String ip) {
        if (ip == null) return false;
        return ip.startsWith("10.") ||
                ip.startsWith("192.168.") ||
                (ip.startsWith("172.") && isInRange(ip, 16, 31)) ||
                ip.equals("127.0.0.1") ||
                ip.equals("0:0:0:0:0:0:0:1");
    }

    private static boolean isInRange(String ip, int start, int end) {
        try {
            String[] parts = ip.split("\\.");
            if (parts.length >= 2) {
                int second = Integer.parseInt(parts[1]);
                return second >= start && second <= end;
            }
        } catch (Exception e) {
            // 忽略解析错误
        }
        return false;
    }

    public static void clearCache() {
        cache.clear();
    }

    public static boolean isDatabaseLoaded() {
        return databaseReader != null;
    }
}
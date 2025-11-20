package com.stream.realtime.lululemon.API2.utis;

import com.alibaba.fastjson2.JSONObject;
import com.maxmind.geoip2.DatabaseReader;
import com.maxmind.geoip2.model.CityResponse;
import com.maxmind.geoip2.record.City;
import com.maxmind.geoip2.record.Country;
import com.maxmind.geoip2.record.Subdivision;
import org.apache.commons.io.IOUtils;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

public class IPLocationUtils {

    private static DatabaseReader reader = null;
    private static Map<String, String> provinceMap = new HashMap<>();
    private static Map<String, String> cityMap = new HashMap<>();

    static {
        // 加载GeoIP数据库
        loadGeoIPDatabase();
        // 加载地名映射
        loadLocationMapping();
    }

    private static void loadGeoIPDatabase() {
        try {
            String absolutePath = "D:\\ider\\2301user\\steam-dba-prod\\stream-realtime\\src\\main\\resources\\GeoLite2-City.mmdb";
            File database = new File(absolutePath);

            if (database.exists()) {
                reader = new DatabaseReader.Builder(database).build();
                System.out.println("GeoIP数据库加载成功: " + absolutePath);
            } else {
                System.err.println("GeoIP数据库文件未找到: " + absolutePath);
                reader = null;
            }
        } catch (IOException e) {
            System.err.println("加载GeoIP数据库失败: " + e.getMessage());
            reader = null;
        }
    }

    private static void loadLocationMapping() {
        try {
            // 尝试多种加载方式
            InputStream inputStream = null;

            // 方式1: 使用ClassLoader
            inputStream = IPLocationUtils.class.getClassLoader().getResourceAsStream("location_mapping.json");

            // 方式2: 如果方式1失败，使用绝对路径
            if (inputStream == null) {
                String absolutePath = "D:\\ider\\2301user\\steam-dba-prod\\stream-realtime\\src\\main\\resources\\location_mapping.json";
                File file = new File(absolutePath);
                if (file.exists()) {
                    inputStream = new FileInputStream(file);
                    System.out.println("使用绝对路径加载映射文件: " + absolutePath);
                }
            }

            if (inputStream == null) {
                System.err.println("地名映射文件未找到: location_mapping.json");
                // 使用内置的默认映射作为fallback
                loadDefaultMapping();
                return;
            }

            String jsonContent = IOUtils.toString(inputStream, StandardCharsets.UTF_8);
            JSONObject mapping = JSONObject.parse(jsonContent);

            // 加载省份映射
            JSONObject provinces = mapping.getJSONObject("provinces");
            if (provinces != null) {
                for (String key : provinces.keySet()) {
                    String value = provinces.getString(key);
                    provinceMap.put(key, value);
                    System.out.println("加载省份映射: " + key + " -> " + value);
                }
            }

            // 加载城市映射
            JSONObject cities = mapping.getJSONObject("cities");
            if (cities != null) {
                for (String key : cities.keySet()) {
                    String value = cities.getString(key);
                    cityMap.put(key, value);
                    System.out.println("加载城市映射: " + key + " -> " + value);
                }
            }

            System.out.println("地名映射加载成功: " + provinceMap.size() + " 个省份, " + cityMap.size() + " 个城市");
            inputStream.close();

        } catch (IOException e) {
            System.err.println("加载地名映射文件失败: " + e.getMessage());
            // 使用内置的默认映射作为fallback
            loadDefaultMapping();
        }
    }

    // 添加默认映射作为fallback
    private static void loadDefaultMapping() {
        System.out.println("使用默认内置映射");

        // 添加关键的城市映射
        cityMap.put("Hohhot", "呼和浩特市");
        cityMap.put("Yinchuan", "银川市");
        cityMap.put("Nanning", "南宁市");
        cityMap.put("Chifeng", "赤峰市");
        cityMap.put("Donglongcun", "东龙村");
        cityMap.put("Guangxi", "广西");

        // 添加其他必要的映射
        cityMap.put("Shenzhen", "深圳市");
        cityMap.put("Foshan", "佛山市");
        cityMap.put("Zhuhai", "珠海市");
        cityMap.put("Zhongshan", "中山市");
        cityMap.put("Liupanshui", "六盘水市");

        cityMap.put("Zunyi", "遵义市");


    }

    public static String getFullLocationFromIP(String ip) {
        if (ip == null || ip.trim().isEmpty() || "unknown".equalsIgnoreCase(ip)) {
            return "未知 未知 未知 未知";
        }

        if (isPrivateIP(ip)) {
            return "内网 内网 内网 内网";
        }

        if (reader != null) {
            try {
                return getFullLocationFromGeoIP(ip);
            } catch (Exception e) {
                System.err.println("GeoIP查询失败: " + e.getMessage());
            }
        }

        return "未知 未知 未知 未知";
    }

    private static String getFullLocationFromGeoIP(String ip) throws Exception {
        InetAddress ipAddress = InetAddress.getByName(ip);
        CityResponse response = reader.city(ipAddress);

        StringBuilder location = new StringBuilder();

        // 国家
        Country country = response.getCountry();
        String countryName = "未知";
        if (country != null && country.getName() != null) {
            countryName = formatCountryName(country.getName());
        }
        location.append(countryName).append(" ");

        // 省份
        Subdivision subdivision = response.getMostSpecificSubdivision();
        String provinceName = "未知";
        if (subdivision != null && subdivision.getName() != null) {
            provinceName = formatProvinceName(subdivision.getName());
        }
        location.append(provinceName).append(" ");

        // 城市
        City city = response.getCity();
        String cityName = "未知";
        if (city != null && city.getName() != null) {
            cityName = formatCityName(city.getName());
        }
        location.append(cityName).append(" ");

        // 运营商
        String isp = getISPFromIP(ip);
        location.append(isp);

        String result = location.toString();
        System.out.println("IP解析结果: " + ip + " -> " + result);
        return result;
    }

    /**
     * 根据IP段判断运营商（改进版）
     */
    /**
     * 根据IP段判断运营商（简化实用版）
     */
    private static String getISPFromIP(String ip) {
        if (ip == null) return "未知";

        // 提取IP的前两个字节
        String[] ipParts = ip.split("\\.");
        if (ipParts.length < 2) return "未知";

        int firstByte = Integer.parseInt(ipParts[0]);
        int secondByte = Integer.parseInt(ipParts[1]);

        // 移动主要IP段
        if (firstByte == 39 && secondByte >= 128 && secondByte <= 191) {
            return "移动";
        }
        if (firstByte == 111 || firstByte == 112 || firstByte == 113 || firstByte == 114 || firstByte == 115) {
            if (secondByte >= 0 && secondByte <= 255) return "移动";
        }
        if (firstByte == 117 || firstByte == 118 || firstByte == 120 || firstByte == 121 || firstByte == 122) {
            if (secondByte >= 0 && secondByte <= 255) return "移动";
        }
        if (firstByte == 123 || firstByte == 124 || firstByte == 125) {
            if (secondByte >= 0 && secondByte <= 255) return "移动";
        }
        if (firstByte == 183 || firstByte == 211 || firstByte == 218 || firstByte == 219 || firstByte == 220 || firstByte == 221) {
            if (secondByte >= 0 && secondByte <= 255) return "移动";
        }

        // 电信主要IP段
        if (firstByte == 36 || firstByte == 39 || firstByte == 42 || firstByte == 49 ||
                firstByte == 58 || firstByte == 59 || firstByte == 61 || firstByte == 106 ||
                firstByte == 110 || firstByte == 111 || firstByte == 112 || firstByte == 113 ||
                firstByte == 114 || firstByte == 115 || firstByte == 116 || firstByte == 117 ||
                firstByte == 118 || firstByte == 119 || firstByte == 120 || firstByte == 121 ||
                firstByte == 122 || firstByte == 123 || firstByte == 124 || firstByte == 125 ||
                firstByte == 171 || firstByte == 175 || firstByte == 180 || firstByte == 182 ||
                firstByte == 183 || firstByte == 202 || firstByte == 203 || firstByte == 210 ||
                firstByte == 218 || firstByte == 219 || firstByte == 220 || firstByte == 221 ||
                firstByte == 222) {
            return "电信";
        }

        // 剩下的默认为联通
        return "联通";
    }

    private static boolean isPrivateIP(String ip) {
        return ip.startsWith("192.168.") ||
                ip.startsWith("10.") ||
                (ip.startsWith("172.") && isInPrivateRange(ip));
    }

    private static boolean isInPrivateRange(String ip) {
        if (ip.startsWith("172.")) {
            String[] parts = ip.split("\\.");
            if (parts.length >= 2) {
                int second = Integer.parseInt(parts[1]);
                return second >= 16 && second <= 31;
            }
        }
        return false;
    }

    private static String formatCountryName(String countryName) {
        if ("China".equals(countryName) || "CN".equals(countryName)) {
            return "中国";
        }
        return countryName;
    }

    private static String formatProvinceName(String provinceName) {
        if (provinceName == null) return "未知";

        // 从映射表中查找
        String result = provinceMap.get(provinceName);
        if (result != null) {
            return result;
        }

        // 智能匹配
        if (provinceName.contains("Ningxia")) return "宁夏回族自治区";
        if (provinceName.contains("Inner Mongolia")) return "内蒙古自治区";
        if (provinceName.contains("Xinjiang")) return "新疆维吾尔自治区";
        if (provinceName.contains("Guangxi")) return "广西壮族自治区";
        if (provinceName.contains("Tibet")) return "西藏自治区";

        System.err.println("未知省份名称: " + provinceName);
        return "未知";
    }

    private static String formatCityName(String cityName) {
        if (cityName == null) return "未知";

        // 从映射表中查找
        String result = cityMap.get(cityName);
        if (result != null) {
            return result;
        }

        System.err.println("未知城市名称: " + cityName);

        // 如果不在映射表中，但看起来像英文，直接返回原名称（后续可以补充到JSON中）
        if (cityName.matches("[a-zA-Z]+")) {
            return cityName;
        }

        return "未知";
    }

    public static String extractFullLocation(JSONObject jsonObject) {
        if (jsonObject == null) {
            return "未知 未知 未知 未知";
        }

        JSONObject gis = jsonObject.getJSONObject("gis");
        if (gis != null) {
            String ip = gis.getString("ip");
            if (ip != null && !ip.trim().isEmpty()) {
                String location = getFullLocationFromIP(ip);
                System.out.println("IP解析详情 - IP: " + ip + ", 位置: " + location);
                return location;
            }
        }

        return "未知 未知 未知 未知";
    }

    public static String extractProvince(JSONObject jsonObject) {
        String fullLocation = extractFullLocation(jsonObject);
        String[] parts = fullLocation.split(" ");
        if (parts.length >= 2) {
            return parts[1];
        }
        return "未知";
    }

    /**
     * 重新加载映射文件（用于热更新）
     */
    public static void reloadMapping() {
        provinceMap.clear();
        cityMap.clear();
        loadLocationMapping();
    }
}
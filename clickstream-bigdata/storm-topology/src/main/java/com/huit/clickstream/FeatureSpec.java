package com.huit.clickstream;

import java.io.Serializable;
import java.util.Arrays;
import java.util.List;

/**
 * FeatureSpec — Đặc tả chuẩn hóa vector 20 đặc trưng (Streaming Feature Store).
 * Đảm bảo 100% đồng bộ giữa Python offline training (session_sim.py) và Java online inference.
 */
public class FeatureSpec implements Serializable {

    public static final List<String> FEATURE_NAMES = Arrays.asList(
            "cart_value_log",     // 0: log1p(tổng giá trị giỏ hàng VNĐ)
            "item_count",         // 1: số sản phẩm đang có trong giỏ
            "n_add",              // 2: tổng số lần add_to_cart trong phiên
            "n_remove",           // 3: tổng số lần remove_cart
            "n_view",             // 4: tổng số lượt xem sản phẩm
            "n_search",           // 5: tổng số lượt tìm kiếm
            "remove_ratio",       // 6: tỷ lệ xóa giỏ = n_remove / max(1, n_add)
            "n_view_after_add",   // 7: số lượt xem sản phẩm sau lần add_to_cart gần nhất
            "idle_s",             // 8: số giây im lặng kể từ thao tác cuối (clip 0..600)
            "session_age_s",      // 9: tuổi của phiên tính bằng giây (clip 0..3600)
            "dwell_avg_s",        // 10: thời gian lưu lại trung bình trên mỗi trang (giây)
            "hour_sin",           // 11: sin(2π * local_hour / 24)
            "hour_cos",           // 12: cos(2π * local_hour / 24)
            "is_mobile",          // 13: 1 nếu device == mobile, ngược lại 0
            "is_returning",       // 14: 1 nếu là khách quay lại, 0 nếu khách mới
            "ref_ads",            // 15: 1 nếu nguồn truy cập từ quảng cáo
            "ref_email",          // 16: 1 nếu nguồn truy cập từ email marketing
            "ref_social",         // 17: 1 nếu nguồn truy cập từ mạng xã hội
            "hist_conv_rate",     // 18: tỷ lệ mua hàng lịch sử = (orders + 1) / (sessions + 3)
            "hist_sessions_log"   // 19: log1p(số phiên trong quá khứ của người dùng)
    );

    public static final int N_FEATURES = FEATURE_NAMES.size();

    /**
     * Chuyển đổi trạng thái phiên thành vector double[20]
     */
    public static double[] extractFeatures(
            double cartValue,
            int itemCount,
            int nAdd,
            int nRemove,
            int nView,
            int nSearch,
            int nViewAfterAdd,
            double idleS,
            double sessionAgeS,
            double dwellAvgS,
            double localHour,
            String device,
            int isReturning,
            String referrer,
            int histOrders,
            int histSessions
    ) {
        double[] f = new double[N_FEATURES];
        f[0] = Math.log1p(Math.max(0.0, cartValue));
        f[1] = itemCount;
        f[2] = nAdd;
        f[3] = nRemove;
        f[4] = nView;
        f[5] = nSearch;
        f[6] = (double) nRemove / Math.max(1.0, nAdd);
        f[7] = nViewAfterAdd;
        f[8] = Math.min(600.0, Math.max(0.0, idleS));
        f[9] = Math.min(3600.0, Math.max(0.0, sessionAgeS));
        f[10] = Math.max(0.0, dwellAvgS);
        f[11] = Math.sin(2.0 * Math.PI * localHour / 24.0);
        f[12] = Math.cos(2.0 * Math.PI * localHour / 24.0);
        f[13] = "mobile".equalsIgnoreCase(device) ? 1.0 : 0.0;
        f[14] = isReturning > 0 ? 1.0 : 0.0;
        f[15] = "ads".equalsIgnoreCase(referrer) ? 1.0 : 0.0;
        f[16] = "email".equalsIgnoreCase(referrer) ? 1.0 : 0.0;
        f[17] = "social".equalsIgnoreCase(referrer) ? 1.0 : 0.0;
        f[18] = ((double) histOrders + 1.0) / ((double) histSessions + 3.0);
        f[19] = Math.log1p(Math.max(0.0, histSessions));
        return f;
    }
}

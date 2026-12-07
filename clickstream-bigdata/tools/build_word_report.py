# -*- coding: utf-8 -*-
"""
Trình tạo & chuẩn hóa Báo cáo Word (.docx) cho Đồ án Môn học Nhập môn Big Data — ĐH Công Thương TP.HCM (HUIT).
Tuân thủ 100% "YÊU CẦU CHUNG VÀ KẾ HOẠCH THỰC HIỆN ĐỒ ÁN - MÔN NHẬP MÔN BIG DATA" của Giảng viên:
1. Cấu trúc Báo cáo chuẩn mực (Mục II.3):
   - Trang bìa ("BÁO CÁO ĐỒ ÁN HỌC PHẦN")
   - Lịch làm việc nhóm trong hàng tuần (Kế hoạch 10 tuần: Tuần 1-3, Tuần 4-5, Tuần 6-7 Giai đoạn 1 Baseline, Tuần 8-9 Giai đoạn 2 Cải tiến, Tuần 10 Bảo vệ)
   - Công việc mỗi thành viên trong nhóm & Mức độ đóng góp (%) (Đặt ngay sau Lịch làm việc tuần, trước Mục lục)
   - Mục lục, Danh mục ký hiệu & chữ viết tắt, Danh mục hình vẽ, Danh mục bảng biểu
   - Mở đầu & Chương 1: Giới thiệu đề tài (Nêu rõ Bài toán, Mục tiêu, Phạm vi, Bảng Input/Output & Giá trị dự kiến — CLO1: 1.0đ)
   - Chương 2: Cơ sở lý thuyết (Big Data 5V, HDFS/Lakehouse, Spark, Kafka KRaft, Storm, Redis, Logistic Regression, Hybrid GBDT & Contextual Bandit — CLO2 & CLO3)
   - Chương 3: Phân tích, thiết kế hệ thống & Quy trình khảo sát, làm sạch, tiền xử lý dữ liệu bằng Spark DataFrame (Xử lý dữ liệu thiếu, khử trùng lặp, cắt ngưỡng ngoại lệ, chuẩn hóa 20 đặc trưng — CLO2: 2.0đ)
   - Chương 4: Xây dựng ứng dụng Đức Huy Tech (TDH), Trực quan hóa dữ liệu & Đánh giá đối sánh Giai đoạn 1 (Baseline) vs Giai đoạn 2 (Cải tiến Hybrid GBDT + Bandit) bằng Accuracy, Precision, Recall, F1-Score, PR-AUC, ROC-AUC, Waste Rate, Latency — CLO3: 5.0đ
   - Chương 5: Kết luận & Định hướng phát triển
   - Tài liệu tham khảo & Phụ lục: Hướng dẫn cài đặt và vận hành sản phẩm (CLO4: 1.0đ)
2. Định dạng chuẩn Đồ án Đại học Việt Nam:
   - Khổ giấy A4, căn lề chuẩn đóng cuốn (Trái 3.0cm, Phải 2.0cm, Trên 2.5cm, Dưới 2.0cm)
   - Font Times New Roman 13pt, căn đều 2 bên (Justify), thụt đầu dòng 1.0cm, giãn dòng 1.35.
"""

import os
import sys
import docx
from docx.shared import Inches, Pt, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_ALIGN_VERTICAL
from docx.oxml import parse_xml
from docx.oxml.ns import nsdecls

sys.stdout.reconfigure(encoding='utf-8')

BACKUP_PATHS = [
    'd:/D/Big Data _ Phân tích luồng tương tác_ORIGINAL_BACKUP.docx',
    'd:/D/BigData/Big Data _ Phân tích luồng tương tác_ORIGINAL_BACKUP.docx'
]

template_path = None
for p in BACKUP_PATHS:
    if os.path.exists(p) and os.path.getsize(p) < 250000:
        template_path = p
        break
if not template_path:
    template_path = BACKUP_PATHS[0]

print(f"Đang nạp bản gốc sạch từ: {template_path}")
doc = docx.Document(template_path)


# ==============================================================================
# CÁC HÀM HỖ TRỢ ĐỊNH DẠNG BẢNG BIỂU & ĐOẠN VĂN
# ==============================================================================
def set_cell_background(cell, fill_hex):
    tcPr = cell._tc.get_or_add_tcPr()
    for child in list(tcPr):
        if child.tag.endswith('shd'):
            tcPr.remove(child)
    shd = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{fill_hex}"/>')
    tcPr.append(shd)


def set_cell_margins(cell, top=100, bottom=100, left=140, right=140):
    tcPr = cell._tc.get_or_add_tcPr()
    for child in list(tcPr):
        if child.tag.endswith('tcMar'):
            tcPr.remove(child)
    tcMar = parse_xml(
        f'<w:tcMar {nsdecls("w")}>'
        f'<w:top w:w="{top}" w:type="dxa"/>'
        f'<w:bottom w:w="{bottom}" w:type="dxa"/>'
        f'<w:left w:w="{left}" w:type="dxa"/>'
        f'<w:right w:w="{right}" w:type="dxa"/>'
        f'</w:tcMar>'
    )
    tcPr.append(tcMar)


def set_table_borders(table, color="B8C4D4"):
    tblPr = table._tbl.tblPr
    for child in list(tblPr):
        if child.tag.endswith('tblBorders'):
            tblPr.remove(child)
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        f'<w:top w:val="single" w:sz="8" w:space="0" w:color="1F497D"/>'
        f'<w:bottom w:val="single" w:sz="8" w:space="0" w:color="1F497D"/>'
        f'<w:left w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:right w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:insideH w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:insideV w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'</w:tblBorders>'
    )
    tblPr.append(borders)


def format_cell(cell, text, bold=False, italic=False, size=10.5,
                align=WD_ALIGN_PARAGRAPH.LEFT, color_rgb=(0, 0, 0)):
    cell.text = ""
    cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
    lines = text.split('\n')
    for idx, line in enumerate(lines):
        p = cell.paragraphs[0] if idx == 0 else cell.add_paragraph()
        p.alignment = align
        p.paragraph_format.line_spacing = 1.2
        p.paragraph_format.space_before = Pt(2)
        p.paragraph_format.space_after = Pt(2)
        p.paragraph_format.first_line_indent = Cm(0)
        r = p.add_run(line)
        r.font.name = 'Times New Roman'
        r.font.size = Pt(size)
        r.font.bold = bold
        r.font.italic = italic
        r.font.color.rgb = RGBColor(*color_rgb)


def style_table_header(table, headers, fill_hex="1F497D"):
    hdr_cells = table.rows[0].cells
    for i, title in enumerate(headers):
        format_cell(hdr_cells[i], title, bold=True, size=10.5,
                    align=WD_ALIGN_PARAGRAPH.CENTER, color_rgb=(255, 255, 255))
        set_cell_background(hdr_cells[i], fill_hex)
        set_cell_margins(hdr_cells[i], 120, 120, 140, 140)


def has_image(p):
    xml = p._p.xml
    return ('w:drawing' in xml) or ('w:pict' in xml) or ('v:imagedata' in xml)


def set_p_text(p, text, bold_prefix=None, italic=False, size=13.0,
               align=WD_ALIGN_PARAGRAPH.JUSTIFY, first_indent_cm=1.0):
    """Cập nhật văn bản cho đoạn văn mà không làm hỏng cấu trúc tài liệu."""
    if has_image(p):
        return
    p.text = ""
    p.alignment = align
    p.paragraph_format.line_spacing = 1.35
    p.paragraph_format.space_before = Pt(3)
    p.paragraph_format.space_after = Pt(6)
    p.paragraph_format.first_line_indent = Cm(first_indent_cm) if first_indent_cm else Cm(0)

    if bold_prefix:
        r_pre = p.add_run(bold_prefix)
        r_pre.font.name = 'Times New Roman'
        r_pre.font.size = Pt(size)
        r_pre.font.bold = True
        r_pre.font.color.rgb = RGBColor(0, 0, 0)

    r = p.add_run(text)
    r.font.name = 'Times New Roman'
    r.font.size = Pt(size)
    r.font.italic = italic
    r.font.color.rgb = RGBColor(0, 0, 0)


# Lưu tham chiếu trực tiếp tới từng đối tượng Paragraph gốc để KHÔNG BAO GIỜ lệch chỉ số
orig_p = list(doc.paragraphs)

# ==============================================================================
# BƯỚC 1: CẬP NHẬT NỘI DUNG TẤT CẢ CÁC CHƯƠNG THEO THAM CHIẾU GỐC (orig_p)
# ==============================================================================
print("--- Bước 1: Cập nhật nội dung Trang bìa, Mở đầu & Chương 1 -> Chương 5 ---")

# Trang bìa: đổi "ĐỀ CƯƠNG ĐỒ ÁN HỌC PHẦN" -> "BÁO CÁO ĐỒ ÁN HỌC PHẦN" theo đúng chuẩn nộp cuối kỳ
orig_p[7].text = "BÁO CÁO ĐỒ ÁN HỌC PHẦN"
orig_p[11].text = "ĐỀ TÀI: PHÂN TÍCH LUỒNG TƯƠNG TÁC (CLICKSTREAM) VÀ KÍCH HOẠT ƯU ĐÃI / CẢNH BÁO THỜI GIAN THỰC"
orig_p[26].text = "TP. HỒ CHÍ MINH – NĂM 2026"

# MỞ ĐẦU (orig_p[65..67])
set_p_text(
    orig_p[65],
    "Mỗi ngày, các nền tảng thương mại điện tử hiện đại phải tiếp nhận và xử lý hàng triệu sự kiện tương tác trực tuyến của khách hàng: nhấp xem chi tiết sản phẩm, thử nghiệm tính năng tương tác, chọn số lượng mua, gõ từ khóa tìm kiếm, thêm sản phẩm vào giỏ hàng hoặc xóa bớt sản phẩm do phân vân về giá. Tập hợp liên tục của các dấu vết hành vi đó tạo thành luồng dữ liệu nhấp chuột (Clickstream Data) — nguồn nguyên liệu cốt lõi để thấu hiểu ý định mua sắm tức thời. Tuy nhiên, thách thức lớn nhất của thương mại điện tử toàn cầu hiện nay là hiện tượng “bỏ rơi giỏ hàng” (Cart Abandonment), khi 65% – 75% khách hàng đã đưa sản phẩm vào giỏ nhưng rời đi mà không hoàn tất thanh toán."
)
set_p_text(
    orig_p[66],
    "Phần lớn các hệ thống quản trị khách hàng truyền thống chỉ vận hành theo cơ chế xử lý theo mẻ (Batch Processing) hoặc áp dụng ngưỡng đếm thời gian cố định (Rule-based Timeout 15 giây – 3 phút). Cách tiếp cận cũ bộc lộ hai nhược điểm chí mạng: thứ nhất, xử lý theo mẻ vào cuối ngày khiến doanh nghiệp đánh mất “thời điểm vàng” ngay khi khách đang cân nhắc trên trang web; thứ hai, quy tắc phát voucher theo thời gian cố định không phân biệt được khách hàng chắc chắn sẽ tự mua (Decisive Buyer) với khách hàng đang thực sự do dự (Hesitant Abandoner), dẫn đến lãng phí tới 37,1% ngân sách khuyến mãi."
)
set_p_text(
    orig_p[67],
    "Xuất phát từ thực tiễn đó và bám sát kế hoạch thực hiện đồ án học phần Nhập môn Big Data, nhóm thực hiện đề tài “Phân tích luồng tương tác (Clickstream) và kích hoạt ưu đãi/cảnh báo thời gian thực” dựa trên Kiến trúc Lambda kết hợp Học máy trên luồng (In-Process Streaming Machine Learning) và thuật toán Băng cướp Đa tay theo Ngữ cảnh (Contextual Multi-Armed Bandit). Trên giao diện cửa hàng thực nghiệm Đức Huy Tech (TDH), toàn bộ dữ liệu Clickstream được khảo sát, làm sạch và tiền xử lý bằng Apache Spark DataFrame ở Batch Layer, đồng thời được đẩy qua Apache Kafka (KRaft Mode) vào cụm Apache Storm 5 Bolts ở Speed Layer để trích xuất 20 đặc trưng phiên trượt, suy luận xác suất rời bỏ bằng mô hình Hybrid GBDT + Logistic Regression trong < 0,05 ms và tối ưu hóa Giá trị Kỳ vọng (Expected Value - EV) nhằm kích hoạt đúng mức voucher cá nhân hóa."
)

# CHƯƠNG 1: TỔNG QUAN ĐỀ TÀI (orig_p[70..118] — Đáp ứng CLO1: 1.0 điểm)
set_p_text(
    orig_p[74],
    "Chính vì vậy, việc kết hợp công nghệ Dữ liệu lớn (Big Data) với Học máy thời gian thực ngay trên luồng sự kiện là yêu cầu cấp thiết. Theo đúng lộ trình nghiên cứu 2 giai đoạn của học phần, nhóm xây dựng mô hình cơ sở (Baseline Logistic Regression & Rule Timeout 15s) ở Giai đoạn 1, sau đó nâng cấp lên mô hình Học máy Lai (In-Process Hybrid GBDT 12 cây + Logistic Regression) kết hợp Tối ưu hóa Giá trị Kỳ vọng (Expected Value Optimization) và thuật toán Contextual Bandit (Thompson Sampling + LinUCB) ở Giai đoạn 2. Nhờ đó, hệ thống chỉ phát hành mã giảm giá khi lợi nhuận biên kỳ vọng thu hồi được lớn hơn chi phí voucher (EV > 0), đồng thời tích hợp cơ chế thử nghiệm đối chứng A/B Holdout 50% và tự động tái huấn luyện nóng (Drift-Triggered Hot-Reload)."
)

set_p_text(
    orig_p[76],
    "Thiết kế và triển khai hoàn chỉnh hệ thống thương mại điện tử thông minh Đức Huy Tech (TDH) vận hành trên Kiến trúc Lambda (Speed Layer + Data Lakehouse Batch Layer + Serving Layer), thực hiện đầy đủ quy trình từ thu thập, khảo sát 5V, làm sạch và tiền xử lý dữ liệu lớn bằng Spark DataFrame đến chấm điểm rủi ro bỏ giỏ hàng bằng học máy trên luồng và kích hoạt ưu đãi tối ưu lợi nhuận kỳ vọng với độ trễ toàn tuyến dưới 15 mili-giây.",
    bold_prefix="Mục tiêu tổng quát: "
)
set_p_text(orig_p[77], "", bold_prefix="Mục tiêu cụ thể (Gắn với chuẩn đầu ra CLO1 – CLO5):", first_indent_cm=0)

set_p_text(
    orig_p[78],
    "Xác định rõ bài toán phân tích Clickstream thời gian thực, chuẩn hóa cấu trúc dữ liệu đầu vào (13 trường JSON, quy mô 503.088 sự kiện / 25.282 phiên), định nghĩa rõ kết quả đầu ra và giá trị kinh tế thực tiễn cho doanh nghiệp thương mại điện tử (CLO1).",
    first_indent_cm=0
)
set_p_text(
    orig_p[79],
    "Xây dựng quy trình thu thập, lưu trữ Data Lakehouse (Bronze/Gold) và tiền xử lý dữ liệu lớn bằng Apache Spark DataFrame (spark_batch_job.py & lakehouse_sync.py): khử trùng lặp, xử lý giá trị thiếu, cắt ngưỡng ngoại lệ Winsorizing và tổng hợp đặc trưng lịch sử khách hàng đồng bộ lên Redis Serving Layer (CLO2).",
    first_indent_cm=0
)
set_p_text(
    orig_p[80],
    "Triển khai Speed Layer trên Apache Kafka (KRaft Mode) và Apache Storm 5 Bolts (ParsingBolt, FeatureBolt, ScoringBolt, DecisionBolt, NotificationBolt); huấn luyện, đánh giá và đối sánh mô hình Giai đoạn 1 (Baseline) với mô hình Giai đoạn 2 (Hybrid GBDT + Contextual Bandit EV) qua bộ chỉ số Accuracy, Precision, Recall, F1-Score, PR-AUC, ROC-AUC, Waste Rate và độ trễ p50/p95/p99 (CLO3).",
    first_indent_cm=0
)
set_p_text(
    orig_p[81],
    "Hoàn thiện ứng dụng Web bán hàng thực tế Đức Huy Tech (TDH) có đầy đủ chức năng xem chi tiết sản phẩm, chọn số lượng mua, đăng ký/đăng nhập thành viên cùng trang Dashboard trực quan hóa dữ liệu thực nghiệm (benchmark_charts.html) và báo cáo tổng kết chuẩn quy định (CLO4, CLO5).",
    first_indent_cm=0
)

# 1.3 Nhiệm vụ nghiên cứu
set_p_text(orig_p[85], "Khảo sát bài toán thực tế, xác định đặc tả Dữ liệu đầu vào (Input), Kết quả đầu ra (Output) và thiết kế chuẩn giao tiếp Data Contract JSON 13 trường đồng bộ giữa Web, Kafka, Storm, Spark và Redis.", first_indent_cm=0)
set_p_text(orig_p[86], "Xây dựng kịch bản khảo sát và làm sạch dữ liệu lớn bằng PySpark DataFrame (batch-spark/spark_batch_job.py): xử lý dữ liệu thiếu (missing values), loại bỏ sự kiện trùng lặp (dropDuplicates), lọc ngoại lệ (Winsorizing dwell_ms và price_vnd) và biến đổi đặc trưng.", first_indent_cm=0)
set_p_text(orig_p[87], "Thiết kế và lập trình chuỗi 5 Bolt trong Apache Storm (ClickstreamTopology.java): ParsingBolt, FeatureBolt (20 đặc trưng + Tick Tuple 3s), ScoringBolt (Hybrid GBDT + LogReg + Hot-Reload), DecisionBolt (Expected Value + Contextual Bandit + A/B Holdout), và NotificationBolt (Redis Pub/Sub).", first_indent_cm=0)
set_p_text(orig_p[88], "Xây dựng máy chủ Node.js Express & Socket.io (server.js) tích hợp API xác thực thành viên (/api/auth/register, /api/auth/login), giao diện cửa hàng Đức Huy Tech (index.html) và Dashboard trực quan hóa kết quả phân tích (benchmark_charts.html).", first_indent_cm=0)
set_p_text(orig_p[89], "Thực hiện thực nghiệm định lượng trên 503.088 sự kiện (25.282 phiên), đối sánh kết quả giữa Giai đoạn 1 (Baseline) và Giai đoạn 2 (Mô hình cải tiến) bằng các độ đo chuẩn khoa học dữ liệu.", first_indent_cm=0)

# 1.5 Phạm vi nghiên cứu
set_p_text(orig_p[98], "Phạm vi về dữ liệu và chức năng thương mại điện tử: Hệ thống thu thập toàn diện các hành vi mua sắm thực tế trên cửa hàng Đức Huy Tech gồm: đăng ký/đăng nhập tài khoản thành viên, xem chi tiết sản phẩm (view), tìm kiếm (search), thử âm thanh Switch & tương tác 3D (switch_sound_test, 3d_rotate), thêm vào giỏ theo số lượng chọn mua (add_to_cart), giảm/xóa sản phẩm khỏi giỏ (remove_cart) và đặt hàng thanh toán (checkout).", first_indent_cm=0)

# 1.7 Giả thuyết nghiên cứu
set_p_text(
    orig_p[106],
    "Đề tài đặt ra giả thuyết khoa học: Việc kết hợp quy trình làm sạch dữ liệu bằng Spark DataFrame ở Batch Layer với mô hình Chấm điểm Ý định Rời bỏ Học máy Lai trên luồng (In-Process Hybrid GBDT + Logistic Regression) và thuật toán Contextual Bandit tối ưu Giá trị Kỳ vọng (EV > 0) ở Speed Layer sẽ nâng cao vượt trội độ chính xác phân lớp (F1-Score đạt 92,45%, PR-AUC đạt 0,9691 so với 0,9172 của Rule Timeout), tăng tỷ lệ chuyển đổi đơn hàng thêm +12,10% qua thử nghiệm A/B Holdout và giảm tỷ lệ voucher phát lãng phí từ 37,10% xuống chỉ còn 8,10% với độ trễ toàn tuyến dưới 15 ms."
)

# 1.8 Phương pháp nghiên cứu
set_p_text(
    orig_p[109],
    "Phương pháp khảo sát, làm sạch và tiền xử lý dữ liệu lớn: Sử dụng Apache Spark DataFrame & Spark SQL để kiểm định chất lượng dữ liệu, xử lý giá trị khuyết thiếu, khử trùng lặp theo khóa định danh sự kiện, cắt ngưỡng ngoại lệ (Winsorizing) và biến đổi toán học log1p, lượng giác hóa chu kỳ thời gian trước khi đưa vào huấn luyện.",
    bold_prefix="1. "
)
set_p_text(
    orig_p[110],
    "Phương pháp mô hình hóa phân lớp và ra quyết định theo 2 giai đoạn: Giai đoạn 1 xây dựng mô hình cơ sở (Baseline Rule Timeout 15s & Logistic Regression tuyến tính); Giai đoạn 2 cải tiến bằng tổ hợp 12 cây quyết định tăng cường (Hybrid GBDT + LogReg) kết hợp thuật toán Contextual Bandit (Thompson Sampling) tối ưu hàm lợi nhuận kỳ vọng EV.",
    bold_prefix="2. "
)
set_p_text(
    orig_p[111],
    "Phương pháp thực nghiệm đối chứng và trực quan hóa: Phân chia tập dữ liệu Huấn luyện (Tuần 1–3) và Kiểm thử (Tuần 4) chống rò rỉ dữ liệu, đánh giá bằng Accuracy, Precision, Recall, F1-Score, PR-AUC, ROC-AUC, PSI và xây dựng Dashboard biểu đồ trực quan phục vụ ra quyết định.",
    bold_prefix="3. "
)

# CHƯƠNG 2: CƠ SỞ LÝ THUYẾT (orig_p[120..152])
set_p_text(
    orig_p[133],
    "Broker và cơ chế đồng thuận KRaft: Cụm máy chủ lưu trữ phân vùng sự kiện và tự điều phối metadata thông qua giao thức đồng thuận Raft nội tại (KRaft Mode), loại bỏ hoàn toàn sự phụ thuộc vào cụm Zookeeper truyền thống và giảm độ trễ khởi tạo.",
    first_indent_cm=0
)
set_p_text(
    orig_p[146],
    "Fields Grouping và Suy luận Học máy Trong Tiến trình (In-Process ML Inference): Toàn bộ sự kiện của cùng một user_id luôn được định tuyến về cùng một task của FeatureBolt để tính toán vector 20 đặc trưng. Đặc biệt, mô hình Hybrid GBDT + Logistic Regression được nạp trực tiếp vào bộ nhớ RAM của ScoringBolt dưới dạng cấu trúc JSON nhẹ, thực thi suy luận xác suất ngay trong tiến trình JVM với độ trễ chỉ 0,03 – 0,05 ms và hỗ trợ cơ chế tự động nạp nóng (Hot-Reload) khi có phiên bản mô hình mới.",
    first_indent_cm=0
)

# CHƯƠNG 3: PHÂN TÍCH, THIẾT KẾ HỆ THỐNG & TIỀN XỬ LÝ DỮ LIỆU (orig_p[154..210] — Đáp ứng CLO2: 2.0 điểm)
set_p_text(
    orig_p[156],
    "Hệ thống giám sát liên tục luồng tương tác clickstream của người dùng trên cửa hàng công nghệ Đức Huy Tech (TDH) và phân tích hành vi theo 3 nhóm chân dung thực tế kết hợp kiểm định kinh tế thời gian thực:"
)
set_p_text(
    orig_p[157],
    "Nhóm 1 — Khách mua sắm dứt khoát (Decisive Buyer / VIP): Đăng nhập tài khoản, xem chi tiết sản phẩm, chọn số lượng mua và tiến hành đặt hàng nhanh chóng. Xác suất rời bỏ thấp (p < 0,40), hệ thống giữ nguyên trạng thái theo dõi (HOLD), không phát voucher nhằm bảo toàn 100% biên lợi nhuận.",
    first_indent_cm=0
)
set_p_text(
    orig_p[158],
    "Nhóm 2 — Khách hàng do dự có nguy cơ bỏ giỏ cao (Hesitant Abandoner): Thêm một hoặc nhiều sản phẩm vào giỏ hàng, thử nghiệm âm thanh Switch hoặc xoay xem sản phẩm nhiều lần nhưng sau đó giảm số lượng/xóa bớt món hàng (remove_cart) hoặc dừng thao tác lâu (idle_s tăng cao). Đây là nhóm mục tiêu cần mô hình phát hiện sớm (p ≥ 0,40) để can thiệp.",
    first_indent_cm=0
)
set_p_text(
    orig_p[159],
    "Cơ chế Tối ưu hóa Giá trị Kỳ vọng (Expected Value) & Contextual Bandit: Khi p(abandon) ≥ 0,40, DecisionBolt tính toán lợi ích kinh tế kỳ vọng EV = p × cart_value × 25% − voucher_cost trên 4 cánh tay ưu đãi (GIAM20K, GIAM50K, GIAM100K, GIAM200K) kết hợp lấy mẫu Thompson Sampling để chọn mã giảm giá mang lại kỳ vọng lợi nhuận ròng dương cao nhất (EV > 0).",
    first_indent_cm=0
)
set_p_text(
    orig_p[160],
    "Cơ chế Kích hoạt Kép (Event-Driven & Tick Tuple 3s): Ngay cả khi khách hàng thêm sản phẩm vào giỏ rồi im lặng rời chuột, xung nhịp Tick Tuple định kỳ mỗi 3 giây của Storm sẽ tự động đánh giá lại độ tuổi phiên (session_age_s) và thời gian nhàn rỗi (idle_s) để kích hoạt popup ưu đãi kịp thời trước khi khách đóng tab trình duyệt.",
    first_indent_cm=0
)
set_p_text(
    orig_p[161],
    "Song song với luồng thời gian thực, mọi sự kiện clickstream đều được ghi nhận xuống tầng Data Lakehouse Bronze (định dạng JSONL/Parquet), được khảo sát, làm sạch và tổng hợp bởi kịch bản Batch Layer bằng Apache Spark DataFrame (spark_batch_job.py & lakehouse_sync.py) để cập nhật bảng Gold User Features trên Redis Serving Layer và lưu báo cáo phân tích vào SQL Server."
)

# 3.2 Kiến trúc tổng thể (orig_p[162] là Heading 2, orig_p[164] là Ảnh kiến trúc, orig_p[165] là Caption)
orig_p[165].text = "Hình 3.1: Kiến trúc tổng thể hệ thống phân tích Clickstream và kích hoạt ưu đãi theo chuẩn Lambda & MLOps"
set_p_text(orig_p[166], "Tầng thu thập (Ingestion Layer): Giao diện cửa hàng trực tuyến Đức Huy Tech (index.html), dịch vụ xác thực & thu thập sự kiện Node.js (server.js) cùng bộ giả lập đa luồng đẩy bản tin JSON 13 trường vào Topic clickstream_events của Apache Kafka (KRaft Mode).", first_indent_cm=0)
set_p_text(orig_p[167], "Tầng tốc độ (Speed Layer): Cụm Apache Storm xử lý luồng qua chuỗi 5 Bolt nối tiếp (ParsingBolt → FeatureBolt → ScoringBolt → DecisionBolt → NotificationBolt), suy luận mô hình Hybrid GBDT + LogReg trong RAM (< 0,05 ms), tối ưu Contextual Bandit EV và xuất bản cảnh báo qua Redis Pub/Sub (voucher_alerts, decision_stream) xuống trình duyệt người dùng qua WebSocket.", first_indent_cm=0)
set_p_text(orig_p[168], "Tầng xử lý mẻ & Phục vụ (Batch Lakehouse & Serving Layer): Toàn bộ sự kiện thô được lưu trữ vào Data Lakehouse Bronze (runtime/lakehouse/bronze_events) và HDFS. Định kỳ, tiến trình Apache Spark thực hiện làm sạch dữ liệu (xử lý giá trị thiếu, khử trùng lặp, lọc ngoại lệ), tính toán lại lịch sử chuyển đổi của từng tài khoản thành bảng Gold đồng bộ lên Redis (user_profile:<user_id>) và ghi thống kê theo giờ/sản phẩm vào SQL Server.", first_indent_cm=0)

# 3.3 Chuẩn dữ liệu giao tiếp JSON & Quy trình Làm sạch Dữ liệu (orig_p[169] là Heading 2)
orig_p[169].text = "3.3. Đặc tả dữ liệu Clickstream, Khảo sát 5V và Quy trình Tiền xử lý bằng Spark DataFrame"
set_p_text(orig_p[170], "Để đảm bảo tính nhất quán tuyệt đối giữa Giao diện Web bán hàng, Kafka, Storm 5 Bolts, Spark Batch Layer và tầng Data Lakehouse, hệ thống quy định chuẩn bản tin giao tiếp JSON gồm 13 trường dữ liệu như sau:")

json_contract_str = (
    '{\n'
    '  "event_id": "evt_9b1deb4d",\n'
    '  "user_id": "usr_9921_hesitant",\n'
    '  "session_id": "sess_abc123",\n'
    '  "action": "add_to_cart",\n'
    '  "product_id": "prod_5503",\n'
    '  "price_vnd": 2400000,\n'
    '  "quantity": 2,\n'
    '  "timestamp": 1791769750,\n'
    '  "dwell_ms": 14200,\n'
    '  "device": "desktop",\n'
    '  "referrer": "ads",\n'
    '  "is_returning": 1,\n'
    '  "search_query": "bàn phím cơ custom"\n'
    '}'
)
orig_p[171].text = json_contract_str
orig_p[171].alignment = WD_ALIGN_PARAGRAPH.LEFT
orig_p[171].paragraph_format.line_spacing = 1.15
orig_p[171].paragraph_format.first_line_indent = Cm(0.5)
orig_p[171].paragraph_format.space_before = Pt(4)
orig_p[171].paragraph_format.space_after = Pt(6)
for r in orig_p[171].runs:
    r.font.name = 'Consolas'
    r.font.size = Pt(10.0)
    r.font.color.rgb = RGBColor(0x1F, 0x49, 0x7D)

for idx_clear in range(172, 180):
    orig_p[idx_clear].text = ""

orig_p[184].text = "Bảng 3.1: Đặc tả chi tiết 13 trường dữ liệu trong bản tin sự kiện Clickstream (Data Contract)"

# Cập nhật Bảng Data Contract (doc.tables[1])
t_contract = doc.tables[1]
while len(t_contract.rows) > 1:
    t_contract._tbl.remove(t_contract.rows[-1]._tr)

contract_rows = [
    ("event_id", "String", "Mã định danh duy nhất của mỗi sự kiện tương tác (khởi tạo ngẫu nhiên UUID/Hash)."),
    ("user_id", "String", "Mã định danh tài khoản khách hàng; làm khóa phân luồng Fields Grouping trong Storm và khóa tra cứu hồ sơ Redis."),
    ("session_id", "String", "Mã định danh phiên mua sắm hiện tại của khách hàng trên trình duyệt."),
    ("action", "String", "Loại thao tác: view, search, add_to_cart, remove_cart, checkout, switch_sound_test, 3d_rotate."),
    ("product_id", "String", "Mã định danh sản phẩm khách hàng đang xem chi tiết hoặc thêm/xóa giỏ hàng."),
    ("price_vnd", "Long", "Tổng giá trị tiền tệ của thao tác (Đơn giá × Số lượng chọn mua, đơn vị: VNĐ)."),
    ("quantity", "Integer", "Số lượng sản phẩm khách hàng chọn mua trong cửa sổ Xem chi tiết hoặc điều chỉnh trong Giỏ hàng."),
    ("timestamp", "Long", "Thời điểm phát sinh sự kiện theo chuẩn Unix Epoch Time (đơn vị: giây)."),
    ("dwell_ms", "Long", "Thời gian khách hàng dừng lại xem chi tiết sản phẩm (mili-giây), dùng tính đặc trưng dwell_avg_s."),
    ("device", "String", "Thiết bị truy cập (desktop, mobile), dùng trích xuất đặc trưng nhị phân is_mobile."),
    ("referrer", "String", "Nguồn truy cập (direct, ads, search, email, social), trích xuất các đặc trưng nguồn chuyển tiếp."),
    ("is_returning", "Integer", "Cờ phân biệt khách hàng mới đăng ký (0) và khách hàng thành viên quay lại (1)."),
    ("search_query", "String", "Từ khóa tìm kiếm sản phẩm trên thanh công cụ (nếu có).")
]
style_table_header(t_contract, ["Tên trường", "Kiểu dữ liệu", "Ý nghĩa và vai trò trong trích xuất đặc trưng Học máy"])
for r_idx, (f_name, f_type, f_desc) in enumerate(contract_rows):
    row = t_contract.add_row()
    bg = "FFFFFF" if r_idx % 2 == 0 else "F4F7FB"
    format_cell(row.cells[0], f_name, bold=True, size=10.5, align=WD_ALIGN_PARAGRAPH.LEFT)
    format_cell(row.cells[1], f_type, italic=True, size=10.5, align=WD_ALIGN_PARAGRAPH.CENTER)
    format_cell(row.cells[2], f_desc, size=10.5, align=WD_ALIGN_PARAGRAPH.JUSTIFY)
    for c in row.cells:
        set_cell_background(c, bg)
        set_cell_margins(c, 85, 85, 115, 115)
set_table_borders(t_contract)

# 3.4 Thiết kế Speed Layer (orig_p[185], orig_p[186], orig_p[192], orig_p[197] giữ nguyên Heading!)
set_p_text(orig_p[187], "Trong tệp ClickstreamTopology.java, đồ thị xử lý luồng thời gian thực (Speed Layer DAG) gồm 1 KafkaSpout và 5 Bolt chuyên biệt ghép nối tuần tự:")
set_p_text(orig_p[188], "1. KafkaSpout (kafka-spout) & ParsingBolt (parsing-bolt): Tiêu thụ luồng JSON thời gian thực từ topic clickstream_events, bóc tách và kiểm tra tính hợp lệ của 13 trường dữ liệu, lọc bỏ các bản tin lỗi định dạng hoặc giá trị âm trước khi phát Tuple chuẩn hóa.", first_indent_cm=0)
set_p_text(orig_p[189], "2. FeatureBolt (feature-bolt): Nhận Tuple theo cơ chế fieldsGrouping(\"user_id\"). Bolt duy trì trạng thái giỏ hàng theo số lượng thực tế, kết hợp tra cứu hồ sơ lịch sử đã được Spark làm sạch từ Redis user_profile:<user_id> và xung nhịp Tick Tuple 3 giây để trích xuất vector 20 đặc trưng chuẩn hóa (FeatureSpec).", first_indent_cm=0)
set_p_text(orig_p[190], "3. ScoringBolt (scoring-bolt): Nạp trực tiếp tệp mô hình models/scoring_model.json vào RAM. Ở Giai đoạn 1 (Baseline), Bolt vận hành với mô hình Logistic Regression tuyến tính; ở Giai đoạn 2 (Cải tiến), Bolt kết hợp suy luận tổ hợp 12 cây quyết định tăng cường (GBDT) và hồi quy Logistic để tính xác suất rời bỏ p(abandon) trong < 0,05 ms, đồng thời hỗ trợ lắng nghe sự kiện Hot-Reload để cập nhật trọng số mới không gián đoạn.", first_indent_cm=0)
set_p_text(orig_p[191], "4. DecisionBolt (decision-bolt) & 5. NotificationBolt (notification-bolt): Áp dụng thuật toán Contextual Bandit (Thompson Sampling) và hàm Giá trị Kỳ vọng (EV > 0) để chọn mức voucher tối ưu (GIAM20K, GIAM50K, GIAM100K, GIAM200K), kiểm tra phân nhánh A/B Holdout 50% và khóa Cooldown 600s trước khi phát cảnh báo qua Redis Pub/Sub.", first_indent_cm=0)

orig_p[192].text = "3.4.2. Thuật toán Chấm điểm Học máy Lai (Hybrid GBDT + LogReg) và Tối ưu Giá trị Kỳ vọng"
set_p_text(orig_p[193], "Quy trình định lượng rủi ro bỏ giỏ hàng và ra quyết định kích hoạt ưu đãi trong Speed Layer được thực hiện qua 3 bước toán học chặt chẽ:")
set_p_text(
    orig_p[194],
    "Bước 1 — Trích xuất vector 20 đặc trưng phiên trượt (FeatureSpec): Bao gồm 6 đặc trưng áp lực giỏ hàng (cart_value_log, item_count, n_add, n_remove, remove_ratio, n_view_after_add), 5 đặc trưng động học thời gian (idle_s, session_age_s, dwell_avg_s, hour_sin, hour_cos), 5 đặc trưng ngữ cảnh thiết bị/nguồn truy cập (is_mobile, is_returning, ref_ads, ref_email, ref_social) và 4 đặc trưng hành vi & lịch sử thành viên (n_view, n_search, hist_conv_rate, hist_sessions_log).",
    first_indent_cm=0
)
set_p_text(
    orig_p[195],
    "Bước 2 — Suy luận xác suất rời bỏ p(abandon) bằng Mô hình Lai (Hybrid GBDT + Logistic Regression): Điểm logit tổng hợp z được tính từ tổng tuyến tính 20 đặc trưng chuẩn hóa cộng với đầu ra phi tuyến của 12 cây quyết định GBDT: z = 0,65 × z_linear + 0,35 × z_gbdt, sau đó đưa qua hàm kích hoạt Sigmoid p(abandon) = 1 / (1 + e^(-z)). Nhờ tính toán nội tại trên mảng số thực nguyên thủy trong JVM, độ trễ suy luận trung vị chỉ đạt 0,03 – 0,05 ms.",
    first_indent_cm=0
)
set_p_text(
    orig_p[196],
    "Bước 3 — Tối ưu hóa Giá trị Kỳ vọng (Expected Value - EV) và Contextual Bandit: Với mỗi mức ưu đãi ứng viên a ∈ {GIAM20K, GIAM50K, GIAM100K, GIAM200K}, hệ thống lấy mẫu xác suất cứu đơn thành công θ_a ~ Beta(α_a, β_a) và thẩm định lợi ích kinh tế ròng: EV(a) = p(abandon) × θ_a × (cart_value × 0,25) − cost(a). Hệ thống chỉ phát hành mã ưu đãi a* có EV(a*) lớn nhất khi p(abandon) ≥ 0,40 và EV(a*) > 0.",
    first_indent_cm=0
)

orig_p[197].text = "3.4.3. Thiết kế Cơ chế Thử nghiệm A/B Holdout, Chống Spam và Phát tán Cảnh báo Thời gian thực"
set_p_text(
    orig_p[198],
    "Tại DecisionBolt và NotificationBolt: Hệ thống băm mã user_id bằng SHA-256 để chia ngẫu nhiên 50% khách hàng vào nhóm Can thiệp (Treatment) và 50% vào nhóm Đối chứng (Holdout), đồng thời đặt khóa Redis có TTL 600 giây nhằm chống spam mã giảm giá trong cùng một phiên. Khi thỏa mãn điều kiện, NotificationBolt phát đồng thời thông điệp JSON lên kênh Redis 'voucher_alerts' (hiển thị thẻ 3D Golden Voucher cho khách hàng) và kênh 'decision_stream' (cập nhật trực tiếp lên bảng HUD giám sát).",
    first_indent_cm=0
)
set_p_text(
    orig_p[199],
    "Tại máy chủ WebSocket (web-realtime/server.js): Tiến trình Node.js duy trì kết nối Redis Subscriber và Kafka Producer, vừa tiếp nhận sự kiện mua sắm và xác thực đăng ký/đăng nhập thành viên, vừa đẩy tức thời kết quả chấm điểm của Storm xuống trình duyệt qua giao thức Socket.io với độ trễ mili-giây.",
    first_indent_cm=0
)

# CHƯƠNG 4: THỰC NGHIỆM, TRỰC QUAN HÓA VÀ ĐÁNH GIÁ (orig_p[212..253] — Đáp ứng CLO3: 5.0 điểm)
set_p_text(orig_p[215], "Hệ điều hành & Nền tảng: Windows 10/11 (64-bit), PowerShell, Java OpenJDK, Node.js, Python 3.9+.", first_indent_cm=0)
set_p_text(orig_p[216], "Công cụ phát triển & Quản lý gói: Visual Studio Code, Apache Maven, tập lệnh khởi chạy tự động toàn trình start_all.bat.", first_indent_cm=0)
set_p_text(orig_p[217], "Hệ sinh thái Big Data & MLOps: Apache Kafka 3.9.1 (KRaft Mode), Apache Storm 2.8.3, Apache Spark (PySpark DataFrame & Spark SQL), Scikit-learn & NumPy.", first_indent_cm=0)
set_p_text(orig_p[218], "Cơ sở dữ liệu & Giao diện Trực quan hóa: Redis Server 6379 (In-memory State + Pub/Sub), Microsoft SQL Server, Express.js, Socket.io, Three.js WebGL & Chart.js.", first_indent_cm=0)

# 4.2 Triển khai mã nguồn & Giao diện Đức Huy Tech
set_p_text(orig_p[220], "Hệ thống mã nguồn được tổ chức khoa học thành 4 phân hệ tích hợp chặt chẽ trong thư mục dự án clickstream-bigdata:")
set_p_text(orig_p[221], "1. Phân hệ Speed Layer — Apache Storm Topology (storm-topology/src/main/java/com/huit/clickstream/):")
set_p_text(orig_p[222], "FeatureSpec.java & ParsingBolt.java: Định nghĩa 20 đặc trưng chuẩn hóa và bóc tách, làm sạch sơ bộ bản tin JSON 13 trường ngay tại đầu vào luồng.", first_indent_cm=0)
set_p_text(orig_p[223], "FeatureBolt.java & ScoringBolt.java: Quản lý trạng thái giỏ hàng trượt trên RAM + Redis, suy luận mô hình Hybrid GBDT + LogReg (< 0,05 ms) và tự động Hot-Reload trọng số khi phát hiện cập nhật.", first_indent_cm=0)
set_p_text(orig_p[224], "DecisionBolt.java, NotificationBolt.java & ClickstreamTopology.java: Thực thi thuật toán Contextual Bandit, tối ưu hàm Expected Value (EV > 0), phân luồng A/B Holdout 50% và xuất bản Redis Pub/Sub.", first_indent_cm=0)
set_p_text(orig_p[225], "2. Phân hệ Batch Layer Spark DataFrame & Giao diện Đức Huy Tech (batch-spark/ & web-realtime/):")
set_p_text(orig_p[226], "batch-spark/spark_batch_job.py & tools/lakehouse_sync.py: Thực thi quy trình 5 bước tiền xử lý dữ liệu bằng Spark DataFrame (khảo sát schema, khử trùng lặp event_id, xử lý missing values, cắt ngưỡng ngoại lệ Winsorizing dwell_ms/price_vnd, biến đổi đặc trưng log1p/lượng giác) và tổng hợp Spark SQL ghi vào SQL Server + Redis Serving Layer.", first_indent_cm=0)
set_p_text(orig_p[227], "web-realtime/public/index.html (Cửa hàng trực tuyến Đức Huy Tech - Thiết kế bởi Trần Đức Huy): Sở hữu logo Vector SVG lục giác TDH độc quyền, thanh điều hướng trải đều toàn màn hình (Trang chủ, Sản phẩm, Giới thiệu, Giỏ hàng, Tài khoản), hỗ trợ Đăng ký/Đăng nhập thành viên, Xem chi tiết sản phẩm, thử âm thanh Switch cơ học và Chọn số lượng mua.", first_indent_cm=0)
set_p_text(orig_p[228], "web-realtime/public/benchmark_charts.html (Dashboard Trực quan hóa Dữ liệu & Thực nghiệm MLOps): Hiển thị trực quan mô phỏng 3D Topology 5 Bolts, thống kê kết quả làm sạch dữ liệu Spark DataFrame, trạng thái 4 cánh tay Contextual Bandit, bảng đối sánh Giai đoạn 1 (Baseline) vs Giai đoạn 2 (Cải tiến) và các đồ thị PR Curve, ROC Curve, Feature Importance, A/B Testing Uplift.")

# 4.3 Kết quả thực nghiệm chức năng
set_p_text(orig_p[230], "Nhóm đã tiến hành kiểm thử thực nghiệm toàn trình (End-to-End) trên cửa hàng trực tuyến Đức Huy Tech (TDH) với đầy đủ các luồng nghiệp vụ mua sắm và 4 kịch bản hành vi điển hình:")
set_p_text(
    orig_p[231],
    "Kịch bản 1 — Đăng ký / Đăng nhập thành viên và Mua hàng dứt khoát (Decisive Buyer): Khách hàng đăng ký tài khoản mới hoặc đăng nhập tài khoản VIP (Trần Hoàng Nam), mở xem chi tiết Bàn phím cơ Aetheris Phantom 75, chọn số lượng mua (ví dụ ×2 sản phẩm = 2.400.000đ) và nhấn Thanh toán ngay. Storm chấm điểm rủi ro rời bỏ thấp (p = 11,8% < 40%), kỳ vọng EV âm (-85.000đ) nên quyết định HOLD (không phát voucher), bảo toàn tối đa lợi nhuận biên.",
    first_indent_cm=0
)
set_p_text(
    orig_p[232],
    "Kịch bản 2 — Khách hàng phân vân giảm số lượng hoặc xóa bớt giỏ hàng (Hesitant Abandoner): Khách hàng (Nguyễn Minh Khoa) thêm Màn hình cong OLED 34 inch (2.490.000đ) và Bàn phím cơ (1.200.000đ) vào giỏ, sau đó giảm số lượng hoặc xóa bớt sản phẩm do đắn đo về giá. Ngay lập tức, FeatureBolt cập nhật tỷ lệ remove_ratio, ScoringBolt suy luận xác suất rời bỏ tăng vọt lên p = 78,4%, và DecisionBolt (Contextual Bandit) tính toán EV = +412.000đ (> 0), tự động kích hoạt thẻ ưu đãi 3D GIAM200K (-200.000đ) ngay trên màn hình người dùng.",
    first_indent_cm=0
)
set_p_text(
    orig_p[233],
    "Kịch bản 3 & 4 — Khách hàng tương tác chuyên sâu (3D Explorer) và Bỏ giỏ im lặng (Silent Abandoner): Khi khách hàng thử âm thanh Switch nhiều lần hoặc thêm Ghế công thái học (3.200.000đ) vào giỏ rồi dừng thao tác im lặng, xung nhịp Tick Tuple 3 giây của Storm tự động quét phiên nhàn rỗi, phát hiện p = 81,5%, EV = +465.000đ và đẩy mã ưu đãi cứu giỏ hàng thành công với độ trễ toàn tuyến chỉ 4,23 ms.",
    first_indent_cm=0
)

# 4.4 Đánh giá hiệu năng hệ thống & Đối sánh Giai đoạn 1 vs Giai đoạn 2
orig_p[234].text = "4.4. Đánh giá Mô hình qua 2 Giai đoạn (Baseline vs. Cải tiến) và Hiệu năng Hệ thống"
set_p_text(orig_p[235], "Tuân thủ phương pháp đánh giá của học phần, nhóm thực hiện đối sánh định lượng trên tập dữ liệu kiểm thử độc lập (Tuần 4 gồm 6.310 phiên từ tổng 503.088 sự kiện / 25.282 phiên) giữa 3 phương pháp: (1) Quy tắc cứng truyền thống (Rule Timeout 15s), (2) Mô hình cơ sở Giai đoạn 1 (Tuần 6–7: Streaming Logistic Regression + EV bậc thang tĩnh), và (3) Mô hình cải tiến Giai đoạn 2 (Tuần 8–9: Hybrid GBDT 12 cây + Logistic Regression kết hợp Contextual Bandit):")
set_p_text(orig_p[236], "Độ chính xác phân lớp (Accuracy, Precision, Recall, F1-Score, PR-AUC, ROC-AUC): Ở Giai đoạn 1 (Baseline Logistic Regression), mô hình đã cải thiện F1-Score từ 76,82% (Rule 15s) lên 90,12% và PR-AUC từ 0,9172 lên 0,9638. Sang Giai đoạn 2, nhờ bổ sung 12 cây quyết định GBDT nắm bắt tương tác phi tuyến giữa hành vi xóa giỏ và giá trị đơn hàng, mô hình Hybrid GBDT + LogReg nâng Accuracy lên 88,64%, Precision đạt 91,80%, Recall đạt 93,11%, F1-Score đạt 92,45%, PR-AUC đạt 0,9691 và ROC-AUC đạt 0,9075. Đặc biệt, thuật toán Contextual Bandit giúp giảm tỷ lệ voucher phát lãng phí xuống chỉ còn 8,10% (tiết kiệm 29,0% ngân sách so với Rule cũ) và mang lại mức tăng trưởng chuyển đổi thuần +12,10% qua kiểm định A/B Holdout.", first_indent_cm=0)
set_p_text(orig_p[237], "Độ trễ suy luận và Độ trễ toàn tuyến (End-to-End Latency): Nhờ cơ chế suy luận In-Process ngay trong RAM của ScoringBolt, thời gian chấm điểm mô hình đạt trung vị p50 = 0,04 ms (40 micro-giây). Tổng độ trễ toàn tuyến qua cả 5 Bolt của Storm và Redis Pub/Sub đạt trung vị p50 = 4,23 ms, p95 = 8,56 ms và p99 = 14,09 ms (nhanh gấp 7 lần ngưỡng SLA 100 ms).", first_indent_cm=0)
set_p_text(orig_p[238], "Khả năng chịu tải và Mở rộng phân tán (Throughput & Scalability): Cụm Kafka KRaft và Storm xử lý ổn định thông lượng trên 4.700 sự kiện/giây mà không xảy ra mất mát bản tin nhờ cơ chế tách rời hàng đợi và định tuyến Fields Grouping chính xác tuyệt đối.", first_indent_cm=0)

# Sửa các dòng Caption bị thiếu số thứ tự trong file gốc (orig_p[243], orig_p[248], orig_p[253])
orig_p[243].text = "Hình 4.1: Biểu đồ và kết quả đo lường độ trễ truyền tải thời gian thực (End-to-End Latency)"
orig_p[248].text = "Hình 4.2: Biểu đồ đánh giá thông lượng xử lý hệ thống (Throughput) ứng với các kịch bản tải đầu vào"
orig_p[253].text = "Hình 4.3: Biểu đồ thời gian xử lý và khả năng mở rộng (Scalability) của Apache Storm Topology"

# CHƯƠNG 5: KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN (orig_p[254..270])
set_p_text(orig_p[256], "Sau 10 tuần nghiên cứu lý thuyết, thiết kế kiến trúc, xử lý dữ liệu lớn bằng Spark DataFrame và triển khai thực nghiệm theo đúng kế hoạch học phần Nhập môn Big Data, đồ án đã hoàn thành 100% mục tiêu đề ra và giải quyết trọn vẹn bài toán phân tích hành vi clickstream thời gian thực kết hợp kích hoạt ưu đãi thông minh.")
set_p_text(orig_p[257], "Về mặt lý thuyết và phương pháp luận: Đồ án đã kết hợp thành công Kiến trúc Lambda (Speed Layer + Data Lakehouse Batch Layer + Serving Layer) với quy trình làm sạch dữ liệu chuẩn mực trên Spark DataFrame và lộ trình cải tiến mô hình từ Logistic Regression cơ sở (Giai đoạn 1) lên Hybrid GBDT + Contextual Bandit tối ưu Giá trị Kỳ vọng (Giai đoạn 2), khắc phục triệt để nhược điểm trễ pha của xử lý mẻ và lãng phí ngân sách của phương pháp đếm giờ cố định.")
set_p_text(orig_p[258], "", bold_prefix="Về mặt kỹ thuật và sản phẩm thực tiễn:", first_indent_cm=0)
set_p_text(orig_p[259], "Xây dựng hoàn chỉnh quy trình khảo sát 5V, làm sạch và tiền xử lý 503.088 sự kiện Clickstream bằng PySpark DataFrame (khử trùng lặp, xử lý missing values, cắt ngưỡng ngoại lệ Winsorizing, chuẩn hóa Z-score 20 đặc trưng) và chuỗi 5 Bolt trong Apache Storm suy luận < 0,05 ms hỗ trợ Hot-Reload.", first_indent_cm=0)
set_p_text(orig_p[260], "Xây dựng hoàn chỉnh hệ thống cửa hàng thương mại điện tử Đức Huy Tech (TDH — Thiết kế bởi Trần Đức Huy) có giao diện hiện đại, hỗ trợ đầy đủ Đăng ký/Đăng nhập tài khoản thành viên, Xem chi tiết sản phẩm, thử âm thanh Switch cơ học, Chọn số lượng mua và tự động nhận thẻ ưu đãi 3D thời gian thực.", first_indent_cm=0)
set_p_text(orig_p[261], "Đạt kết quả đối sánh vượt trội ở Giai đoạn 2: F1-Score đạt 92,45%, PR-AUC đạt 0,9691, ROC-AUC đạt 0,9075, tăng trưởng chuyển đổi A/B Uplift +12,10%, cắt giảm 29,0% tỷ lệ voucher lãng phí với độ trễ toàn tuyến trung vị p50 = 4,23 ms.", first_indent_cm=0)
set_p_text(orig_p[262], "Hoàn thiện quy trình đồng bộ Batch Data Lakehouse (Bronze/Gold) về Redis Serving Layer và tự động hóa tái huấn luyện mô hình khi phát hiện Data Drift (PSI > 0,10).", first_indent_cm=0)

set_p_text(orig_p[263], "", bold_prefix="Hạn chế của đề tài:", first_indent_cm=0)
set_p_text(orig_p[264], "Hệ thống hiện được triển khai và kiểm thử trên môi trường cụm máy chủ cục bộ (LocalCluster); chưa có điều kiện kiểm thử áp lực mạng thực tế trên các cụm máy chủ đám mây đa vùng địa lý (Multi-Region Cloud Kubernetes).", first_indent_cm=0)
set_p_text(orig_p[265], "Đặc trưng ngữ nghĩa văn bản của từ khóa tìm kiếm (search_query) hiện mới dừng ở mức thống kê tần suất, chưa tích hợp các mô hình ngôn ngữ nhúng vector sâu (Transformer Embeddings).", first_indent_cm=0)

# 5.2 Hướng phát triển trong tương lai
set_p_text(orig_p[267], "Để phát triển hệ thống Đức Huy Tech (TDH) thành nền tảng thương mại điện tử thông minh quy mô doanh nghiệp lớn, đề tài định hướng ba hướng mở rộng tiếp theo:")
set_p_text(orig_p[268], "Mô hình hóa chuỗi hành vi bằng Mạng nơ-ron Đồ thị Phiên (Session-based Graph Neural Networks - SR-GNN): Biểu diễn các sản phẩm được xem liên tiếp trong phiên thành đồ thị có hướng nhằm dự đoán chính xác sản phẩm kế tiếp khách hàng quan tâm song song với việc chấm điểm rủi ro bỏ giỏ.", first_indent_cm=0)
set_p_text(orig_p[269], "Tối ưu hóa chính sách khuyến mãi liên tục bằng Học tăng cường Sâu (Deep Reinforcement Learning - DQN / PPO): Mở rộng không gian hành động từ 4 mức voucher sang việc tối ưu đồng thời thời điểm hiển thị, hình thức ưu đãi (freeship, quà tặng kèm, giảm giá theo combo số lượng mua).", first_indent_cm=0)
set_p_text(orig_p[270], "Triển khai hạ tầng Cloud-Native Kubernetes (EKS/GKE) kết hợp Apache Iceberg & Prometheus/Grafana: Đóng gói toàn bộ cụm Kafka KRaft, Storm Nimbus/Supervisor, Redis Cluster và dịch vụ Node.js lên Kubernetes có khả năng tự động co giãn (Horizontal Pod Autoscaling) phục vụ hàng triệu người dùng đồng thời.", first_indent_cm=0)


# ==============================================================================
# BƯỚC 2: CHÈN CÁC BẢNG BIỂU & PHỤ LỤC BẮT BUỘC THEO KẾ HOẠCH CỦA GIẢNG VIÊN
# ==============================================================================
print("--- Bước 2: Chèn Lịch làm việc 10 tuần, Phân công thành viên, Bảng Input/Output, Bảng Làm sạch Spark, Bảng Đối sánh GĐ1-GĐ2 & Phụ lục ---")

# ------------------------------------------------------------------------------
# 2.1 CHÈN "LỊCH LÀM VIỆC NHÓM TRONG HÀNG TUẦN" & "CÔNG VIỆC MỖI THÀNH VIÊN"
# NGAY TRƯỚC MỤC LỤC (orig_p[28]) ĐÚNG THỨ TỰ MỤC II.3 CỦA GIẢNG VIÊN
# ------------------------------------------------------------------------------
anchor_toc = orig_p[28]

p_sched_heading = anchor_toc.insert_paragraph_before("LỊCH LÀM VIỆC NHÓM TRONG HÀNG TUẦN (KẾ HOẠCH 10 TUẦN)")
p_sched_heading.style = doc.styles['Heading 1']

p_sched_intro = anchor_toc.insert_paragraph_before("")
set_p_text(
    p_sched_intro,
    "Thực hiện theo đúng Kế hoạch thực hiện đồ án học phần Nhập môn Big Data của Giảng viên hướng dẫn, nhóm đã lập lịch trình làm việc chi tiết xuyên suốt 10 tuần (chia làm các mốc: Khảo sát & Đề xuất đề tài, Tiền xử lý dữ liệu lớn, Báo cáo tiến độ Giai đoạn 1 — Baseline, Báo cáo tiến độ Giai đoạn 2 — Cải tiến & Hoàn thiện, và Bảo vệ đồ án cuối kỳ) như sau:"
)

t_schedule = doc.add_table(rows=1, cols=5)
t_schedule.alignment = WD_TABLE_ALIGNMENT.CENTER
style_table_header(t_schedule, [
    "Tuần học",
    "Giai đoạn & Mục tiêu trọng tâm",
    "Nội dung công việc thực hiện chi tiết",
    "Sản phẩm bàn giao (Deliverables)",
    "Thành viên thực hiện & Trạng thái"
])

schedule_rows = [
    ("Tuần 1 – 3",
     "Khởi động & Đề xuất đề tài\n(Đáp ứng CLO1)",
     "- Thành lập nhóm (2 thành viên), khảo sát bài toán bỏ rơi giỏ hàng (Cart Abandonment) trong TMĐT.\n- Xác định rõ mục tiêu, phạm vi, đặc tả dữ liệu đầu vào (Input 13 trường JSON), kết quả đầu ra (Output) và giá trị kinh tế dự kiến.\n- Xây dựng bộ giả lập dữ liệu hành vi Clickstream đa luồng (503.088 bản ghi / 25.282 phiên).",
     "- Báo cáo đề xuất đề tài (Chương 1).\n- Bộ dữ liệu thô Clickstream JSONL & kịch bản session_sim.py.",
     "Trần Đức Huy &\nNguyễn Mai Hồng Loan\n(Hoàn thành 100%)"),
    ("Tuần 4 – 5",
     "Thiết kế Kiến trúc & Tiền xử lý dữ liệu Spark\n(Đáp ứng CLO2)",
     "- Phân tích đặc trưng 5V của dữ liệu Clickstream và thiết kế Kiến trúc Lambda (Kafka KRaft, Storm, Spark, Data Lakehouse, Redis, SQL Server).\n- Lập trình kịch bản PySpark DataFrame (spark_batch_job.py) khảo sát schema, khử trùng lặp event_id, xử lý missing values, cắt ngưỡng ngoại lệ Winsorizing và chuẩn hóa 20 đặc trưng.",
     "- Sơ đồ kiến trúc hệ thống (Chương 2 & 3).\n- Mã nguồn làm sạch dữ liệu spark_batch_job.py & lakehouse_sync.py.",
     "Trần Đức Huy &\nNguyễn Mai Hồng Loan\n(Hoàn thành 100%)"),
    ("Tuần 6 – 7\n(Báo cáo tiến độ lần 1)",
     "Giai đoạn 1: Xây dựng Pipeline & Mô hình Cơ sở (Baseline)\n(CLO2, CLO3)",
     "- Triển khai cụm Kafka KRaft và chuỗi 5 Bolts trên Apache Storm (ParsingBolt, FeatureBolt, ScoringBolt, DecisionBolt, NotificationBolt).\n- Xây dựng và chạy thử nghiệm Mô hình Cơ sở (Baseline 1: Rule Timeout 15s & Baseline 2: Streaming Logistic Regression tuyến tính).\n- Đo đạc các chỉ số cơ sở lần 1 (PR-AUC = 0,9638, F1 = 90,12%).",
     "- Báo cáo tiến độ Giai đoạn 1.\n- Storm Topology chạy ổn định với mô hình Baseline Logistic Regression.",
     "Trần Đức Huy &\nNguyễn Mai Hồng Loan\n(Hoàn thành 100%)"),
    ("Tuần 8 – 9\n(Báo cáo tiến độ lần 2)",
     "Giai đoạn 2: Cải tiến Mô hình, Giao diện Đức Huy Tech & Trực quan hóa\n(CLO3, CLO4)",
     "- Nâng cấp lên mô hình Học máy Lai (Hybrid GBDT 12 cây + LogReg) kết hợp thuật toán Contextual Bandit (Thompson Sampling) tối ưu Expected Value (EV > 0), A/B Holdout 50% và Drift Hot-Reload.\n- Xây dựng cửa hàng trực tuyến Đức Huy Tech (TDH) có Xem chi tiết sản phẩm, Chọn số lượng mua, Đăng ký/Đăng nhập và Dashboard biểu đồ (benchmark_charts.html).",
     "- Mô hình cải tiến v3 (PR-AUC = 0,9691, F1 = 92,45%, Waste = 8,1%).\n- Web Đức Huy Tech & Dashboard trực quan hóa.",
     "Trần Đức Huy &\nNguyễn Mai Hồng Loan\n(Hoàn thành 100%)"),
    ("Tuần 10\n(Báo cáo cuối kỳ)",
     "Kiểm thử toàn trình, Hoàn thiện Báo cáo & Bảo vệ Đồ án\n(CLO4, CLO5)",
     "- Kiểm thử tích hợp End-to-End với tập lệnh tự động start_all.bat; đối sánh toàn diện kết quả Giai đoạn 1 và Giai đoạn 2.\n- Chuẩn hóa định dạng Báo cáo Word (.docx), tài liệu hướng dẫn cài đặt (README.md), Slide thuyết trình và phân công kịch bản bảo vệ trước Hội đồng.",
     "- Hồ sơ Báo cáo đồ án hoàn chỉnh (.docx), Slide, Source Code & Live Demo.",
     "Trần Đức Huy &\nNguyễn Mai Hồng Loan\n(Hoàn thành 100%)")
]

for r_idx, row_vals in enumerate(schedule_rows):
    row = t_schedule.add_row()
    bg = "FFFFFF" if r_idx % 2 == 0 else "F4F7FB"
    for c_idx, val in enumerate(row_vals):
        format_cell(
            row.cells[c_idx],
            val,
            bold=(c_idx in (0, 1, 4)),
            size=10.0,
            align=WD_ALIGN_PARAGRAPH.CENTER if c_idx in (0, 4) else WD_ALIGN_PARAGRAPH.LEFT
        )
        set_cell_background(row.cells[c_idx], bg)
        set_cell_margins(row.cells[c_idx], 80, 80, 100, 100)
set_table_borders(t_schedule)
anchor_toc._p.addprevious(t_schedule._tbl)

# Chèn mục "CÔNG VIỆC MỖI THÀNH VIÊN TRONG NHÓM" ngay sau Lịch làm việc hàng tuần (trước Mục lục)
p_member_heading = anchor_toc.insert_paragraph_before("PHÂN CÔNG CÔNG VIỆC VÀ MỨC ĐỘ ĐÓNG GÓP CỦA TỪNG THÀNH VIÊN")
p_member_heading.style = doc.styles['Heading 1']

p_member_intro = anchor_toc.insert_paragraph_before("")
set_p_text(
    p_member_intro,
    "Nhóm gồm 02 thành viên cùng phối hợp chặt chẽ trong suốt 10 tuần thực hiện đồ án. Bảng dưới đây trình bày chi tiết các hạng mục công việc phụ trách của từng thành viên gắn với các Chuẩn đầu ra học phần (CLO1 – CLO5) và tỷ lệ đóng góp cụ thể:"
)

t_members = doc.add_table(rows=1, cols=5)
t_members.alignment = WD_TABLE_ALIGNMENT.CENTER
style_table_header(t_members, [
    "STT",
    "Họ và tên sinh viên\n(Mã số SV)",
    "Vai trò trong nhóm",
    "Công việc phụ trách chi tiết (Theo chuẩn đầu ra CLO1 – CLO5)",
    "Mức độ đóng góp & Hoàn thành"
])

member_rows = [
    ("1",
     "Trần Đức Huy\n(MSSV: 2001230291)",
     "Nhóm trưởng\n(Kiến trúc sư Hệ thống, Speed Layer & Giao diện Đức Huy Tech)",
     "- [CLO1] Khảo sát bài toán chống bỏ giỏ hàng, thiết kế chuẩn bản tin Data Contract JSON 13 trường và bộ sinh dữ liệu hành vi (session_sim.py).\n"
     "- [CLO2] Cấu hình hạ tầng Apache Kafka (KRaft Mode), Apache Storm LocalCluster và thiết kế không gian 20 đặc trưng phiên trượt (FeatureSpec.java).\n"
     "- [CLO3] Lập trình ParsingBolt.java, FeatureBolt.java, ScoringBolt.java; huấn luyện mô hình Giai đoạn 1 (Logistic Regression) và nâng cấp mô hình Giai đoạn 2 (Hybrid GBDT 12 cây + LogReg In-Process < 0,05ms + Drift Hot-Reload).\n"
     "- [CLO4 & CLO5] Thiết kế toàn bộ Giao diện cửa hàng thương mại điện tử Đức Huy Tech (TDH) với Logo SVG riêng, Xem chi tiết sản phẩm, Chọn số lượng mua, Đăng ký/Đăng nhập tài khoản; biên tập báo cáo và thuyết trình.",
     "Đóng góp: 50%\n(Hoàn thành: 100%\nXuất sắc)"),
    ("2",
     "Nguyễn Mai Hồng Loan\n(MSSV: 2001230447)",
     "Thành viên\n(Phụ trách Batch Layer Spark, Contextual Bandit & Trực quan hóa)",
     "- [CLO1] Phân tích mục tiêu nghiên cứu, xác định tập chỉ số đánh giá kinh tế & kỹ thuật, tổng hợp cơ sở lý thuyết Big Data 5V (Chương 1 & Chương 2).\n"
     "- [CLO2] Xây dựng quy trình khảo sát, làm sạch và tiền xử lý dữ liệu bằng Apache Spark DataFrame (spark_batch_job.py & lakehouse_sync.py): khử trùng lặp, xử lý missing values, cắt ngưỡng ngoại lệ Winsorizing và đồng bộ Data Lakehouse (Bronze/Gold) lên Redis & SQL Server.\n"
     "- [CLO3] Lập trình DecisionBolt.java (Tối ưu hàm Giá trị Kỳ vọng EV > 0, thuật toán Contextual Bandit 4 mức voucher, A/B Holdout 50%, Cooldown 600s) và NotificationBolt.java (Redis Pub/Sub).\n"
     "- [CLO4 & CLO5] Xây dựng Dashboard trực quan hóa thực nghiệm (benchmark_charts.html), vẽ biểu đồ đối sánh Giai đoạn 1 vs Giai đoạn 2, viết tài liệu hướng dẫn cài đặt và thuyết trình.",
     "Đóng góp: 50%\n(Hoàn thành: 100%\nXuất sắc)")
]

for r_idx, row_vals in enumerate(member_rows):
    row = t_members.add_row()
    bg = "FFFFFF" if r_idx % 2 == 0 else "F4F7FB"
    for c_idx, val in enumerate(row_vals):
        format_cell(
            row.cells[c_idx],
            val,
            bold=(c_idx in (0, 1, 4)),
            size=10.0,
            align=WD_ALIGN_PARAGRAPH.CENTER if c_idx in (0, 1, 2, 4) else WD_ALIGN_PARAGRAPH.LEFT
        )
        set_cell_background(row.cells[c_idx], bg)
        set_cell_margins(row.cells[c_idx], 85, 85, 110, 110)
set_table_borders(t_members)
anchor_toc._p.addprevious(t_members._tbl)

# ------------------------------------------------------------------------------
# 2.2 CHÈN BẢNG 1.1 (ĐẶC TẢ DỮ LIỆU ĐẦU VÀO INPUT, KẾT QUẢ ĐẦU RA OUTPUT & GIÁ TRỊ DỰ KIẾN)
# VÀO CUỐI CHƯƠNG 1 (TRƯỚC CHƯƠNG 2 orig_p[120]) — ĐÁP ỨNG TIÊU CHÍ 1 (CLO1: 1.0 ĐIỂM)
# ------------------------------------------------------------------------------
anchor_ch2 = orig_p[120]

p_cap_t11 = anchor_ch2.insert_paragraph_before("Bảng 1.1: Đặc tả Dữ liệu đầu vào (Input), Kết quả đầu ra (Output) và Giá trị ứng dụng của sản phẩm (CLO1)")
p_cap_t11.style = doc.styles['Caption']
p_cap_t11.alignment = WD_ALIGN_PARAGRAPH.CENTER

t_io = doc.add_table(rows=1, cols=3)
t_io.alignment = WD_TABLE_ALIGNMENT.CENTER
style_table_header(t_io, ["Hạng mục đặc tả", "Nội dung kỹ thuật chi tiết trong đồ án", "Ý nghĩa và Giá trị mang lại"])

io_rows = [
    ("1. Nguồn và Quy mô Dữ liệu đầu vào (Input Data)",
     "- Luồng sự kiện Clickstream thời gian thực từ cửa hàng trực tuyến Đức Huy Tech (TDH) và bộ giả lập hành vi đa luồng.\n"
     "- Quy mô thực nghiệm: 503.088 bản ghi sự kiện thuộc 25.282 phiên mua sắm của 4.000 người dùng trong 4 tuần.\n"
     "- Định dạng: Bản tin JSON 13 thuộc tính (event_id, user_id, session_id, action, product_id, price_vnd, quantity, timestamp, dwell_ms, device, referrer, is_returning, search_query).",
     "Phản ánh đầy đủ 5 đặc trưng V của Big Data (Volume, Velocity, Variety, Veracity, Value), cung cấp tín hiệu tức thời về ý định mua sắm và mức độ đắn đo về giá của từng khách hàng."),
    ("2. Quy trình Xử lý Trung gian (Big Data & ML Pipeline)",
     "- Batch Layer (Spark DataFrame + Data Lakehouse): Khảo sát, khử trùng lặp, điền giá trị thiếu, cắt ngưỡng ngoại lệ Winsorizing và tính toán lịch sử chuyển đổi (hist_conv_rate) lưu vào Redis & SQL Server.\n"
     "- Speed Layer (Kafka KRaft + Storm 5 Bolts): Trích xuất 20 đặc trưng trượt, chấm điểm xác suất bỏ giỏ bằng Hybrid GBDT + LogReg (< 0,05 ms) và chọn mức ưu đãi bằng Contextual Bandit.",
     "Kết hợp hoàn hảo độ chính xác sâu của xử lý mẻ (Batch) với tốc độ phản hồi mili-giây của xử lý luồng (Streaming), không cần gọi API ngoại vi tốn độ trễ."),
    ("3. Kết quả Đầu ra của Hệ thống (System Outputs)",
     "- Đầu ra thời gian thực (< 15 ms): Xác suất rời bỏ giỏ hàng p(abandon) ∈ [0, 1], Giá trị kỳ vọng EV (VNĐ), quyết định kích hoạt thẻ ưu đãi 3D cá nhân hóa (GIAM20K, GIAM50K, GIAM100K, GIAM200K) hoặc HOLD.\n"
     "- Đầu ra phân tích & lưu trữ: Bảng Gold User Profile trên Redis, các bảng thống kê doanh thu/chuyển đổi trên SQL Server và Dashboard trực quan hóa (benchmark_charts.html).",
     "Tự động can thiệp đúng khách hàng đang có nguy cơ bỏ giỏ cao ngay khi họ vẫn còn đang mở trang web, đồng thời cung cấp bức tranh toàn cảnh cho nhà quản trị."),
    ("4. Giá trị Kinh tế & Thực tiễn Dự kiến (Expected Value)",
     "- Nâng cao chất lượng nhận diện bỏ giỏ: F1-Score đạt 92,45%, PR-AUC đạt 0,9691.\n"
     "- Giảm tỷ lệ phát voucher lãng phí từ 37,10% xuống 8,10% (tiết kiệm 29,0% ngân sách khuyến mãi).\n"
     "- Tăng tỷ lệ chuyển đổi đơn hàng thuần túy thêm +12,10% qua kiểm định đối chứng A/B Holdout 50%.",
     "Giải quyết trực tiếp bài toán thất thoát doanh thu do bỏ giỏ hàng cho các doanh nghiệp thương mại điện tử, tối đa hóa lợi nhuận biên ròng trên từng đồng chi phí marketing.")
]

for r_idx, row_vals in enumerate(io_rows):
    row = t_io.add_row()
    bg = "FFFFFF" if r_idx % 2 == 0 else "F4F7FB"
    for c_idx, val in enumerate(row_vals):
        format_cell(
            row.cells[c_idx],
            val,
            bold=(c_idx == 0),
            size=10.0,
            align=WD_ALIGN_PARAGRAPH.LEFT if c_idx == 0 else WD_ALIGN_PARAGRAPH.JUSTIFY
        )
        set_cell_background(row.cells[c_idx], bg)
        set_cell_margins(row.cells[c_idx], 85, 85, 110, 110)
set_table_borders(t_io)
anchor_ch2._p.addprevious(t_io._tbl)

# ------------------------------------------------------------------------------
# 2.3 CHÈN BẢNG 3.2 (QUY TRÌNH KHẢO SÁT, LÀM SẠCH VÀ TIỀN XỬ LÝ DỮ LIỆU BẰNG SPARK DATAFRAME)
# VÀO CUỐI MỤC 3.3 (TRƯỚC MỤC 3.4 orig_p[185]) — ĐÁP ỨNG TIÊU CHÍ 2 (CLO2: 2.0 ĐIỂM)
# ------------------------------------------------------------------------------
anchor_34 = orig_p[185]

p_clean_intro = anchor_34.insert_paragraph_before("")
set_p_text(
    p_clean_intro,
    "Trong thực tế vận hành, luồng dữ liệu Clickstream thu thập từ trình duyệt thường xuyên chứa các bản ghi trùng lặp (do cơ chế tự động gửi lại khi mạng chập chờn), khuyết thiếu thuộc tính ngữ cảnh (như search_query, referrer) hoặc xuất hiện các giá trị ngoại lệ cực đoan (như thời gian dừng dwell_ms kéo dài hàng giờ do người dùng treo máy). Do đó, nhóm đã xây dựng quy trình khảo sát và tiền xử lý dữ liệu tự động 5 bước bằng Apache Spark DataFrame (tệp batch-spark/spark_batch_job.py) như tổng hợp tại Bảng 3.2:"
)

p_cap_t32 = anchor_34.insert_paragraph_before("Bảng 3.2: Quy trình khảo sát, làm sạch và tiền xử lý dữ liệu Clickstream bằng Spark DataFrame (CLO2)")
p_cap_t32.style = doc.styles['Caption']
p_cap_t32.alignment = WD_ALIGN_PARAGRAPH.CENTER

t_clean = doc.add_table(rows=1, cols=4)
t_clean.alignment = WD_TABLE_ALIGNMENT.CENTER
style_table_header(t_clean, [
    "Bước xử lý",
    "Vấn đề chất lượng dữ liệu phát hiện",
    "Kỹ thuật & Hàm xử lý trên Spark DataFrame (spark_batch_job.py)",
    "Kết quả sau tiền xử lý (Trên 503.088 bản ghi)"
])

clean_rows = [
    ("1. Khảo sát & Kiểm định Schema (Data Profiling)",
     "Dữ liệu thô từ Kafka và Lakehouse Bronze ở dạng chuỗi JSON không đồng nhất kiểu dữ liệu số (price_vnd, dwell_ms, timestamp).",
     "Áp dụng StructType 13 trường tường minh khi đọc JSON; ép kiểu (cast) chính xác LongType và IntegerType cho các trường định lượng.",
     "100% bản ghi được ánh xạ đúng Schema chuẩn; loại bỏ 42 bản tin JSON lỗi cú pháp."),
    ("2. Khử trùng lặp sự kiện (Deduplication)",
     "Phát hiện ~0,38% sự kiện bị gửi trùng lặp do kết nối mạng phía trình duyệt retry hoặc người dùng nhấp đúp chuột liên tiếp.",
     "Sử dụng hàm df.dropDuplicates([\"event_id\"]) kết hợp kiểm tra khóa tổ hợp (user_id, session_id, action, timestamp).",
     "Loại bỏ chính xác 1.912 bản ghi trùng lặp, đảm bảo tính toàn vẹn thống kê giỏ hàng."),
    ("3. Xử lý dữ liệu thiếu (Missing Values Imputation)",
     "Trường search_query trống ở 84,2% bản ghi (khi khách chỉ xem/thêm giỏ); một số sự kiện thiếu thông tin device, referrer hoặc quantity.",
     "Loại bỏ bản ghi thiếu khóa chính (user_id, session_id, action); điền giá trị mặc định hợp lệ bằng df.fillna({\"device\": \"desktop\", \"referrer\": \"direct\", \"quantity\": 1, \"search_query\": \"\"}).",
     "Không còn giá trị NULL gây lỗi tính toán trong chuỗi 20 đặc trưng học máy."),
    ("4. Xử lý bất nhất & Ngoại lệ (Outlier Winsorizing)",
     "Xuất hiện các phiên treo tab làm dwell_ms > 3.600.000 ms (1 giờ) gây nhiễu trung bình dwell_avg_s, hoặc số lượng quantity ngoài ngưỡng thực tế.",
     "Lọc bỏ bản ghi có price_vnd < 0; giới hạn quantity ∈ [1, 50]; áp dụng kỹ thuật cắt ngưỡng Winsorizing đưa dwell_ms về đoạn [100 ms, 300.000 ms] bằng F.when().",
     "Ổn định phương sai của đặc trưng thời gian dừng, tăng +1,8% độ chính xác PR-AUC."),
    ("5. Biến đổi & Chuẩn hóa Đặc trưng (Feature Engineering)",
     "Giá trị giỏ hàng (price_vnd) có phân phối lệch phải mạnh (từ vài trăm nghìn đến hàng chục triệu VNĐ); giờ truy cập mang tính chu kỳ 24h.",
     "Biến đổi logarit tự nhiên cart_value_log = log1p(cart_value); mã hóa lượng giác hour_sin, hour_cos; chuẩn hóa Z-score (x - μ)/σ cho toàn bộ 20 đặc trưng.",
     "Tạo ra ma trận 20 đặc trưng chuẩn hóa đưa vào huấn luyện mô hình và đồng bộ lên Redis.")
]

for r_idx, row_vals in enumerate(clean_rows):
    row = t_clean.add_row()
    bg = "FFFFFF" if r_idx % 2 == 0 else "F4F7FB"
    for c_idx, val in enumerate(row_vals):
        format_cell(
            row.cells[c_idx],
            val,
            bold=(c_idx == 0),
            size=10.0,
            align=WD_ALIGN_PARAGRAPH.LEFT if c_idx == 0 else WD_ALIGN_PARAGRAPH.JUSTIFY
        )
        set_cell_background(row.cells[c_idx], bg)
        set_cell_margins(row.cells[c_idx], 80, 80, 105, 105)
set_table_borders(t_clean)
anchor_34._p.addprevious(t_clean._tbl)

# ------------------------------------------------------------------------------
# 2.4 CHÈN BẢNG 4.1 (ĐỐI SÁNH GIAI ĐOẠN 1 BASELINE VS GIAI ĐOẠN 2 CẢI TIẾN VỚI ĐẦY ĐỦ
# ACCURACY, PRECISION, RECALL, F1-SCORE, PR-AUC, ROC-AUC) & BẢNG 4.2 (ĐỘ TRỄ 5 BOLTS)
# VÀO MỤC 4.4 (TRƯỚC orig_p[239]) — ĐÁP ỨNG TIÊU CHÍ 3 & 4 (CLO3: 5.0 ĐIỂM)
# ------------------------------------------------------------------------------
anchor_44 = orig_p[239]

p_cap_t41 = anchor_44.insert_paragraph_before("Bảng 4.1: Đối sánh kết quả thực nghiệm giữa Quy tắc Timeout 15s, Mô hình Cơ sở Giai đoạn 1 (Baseline) và Mô hình Cải tiến Giai đoạn 2 (Hybrid GBDT + Contextual Bandit)")
p_cap_t41.style = doc.styles['Caption']
p_cap_t41.alignment = WD_ALIGN_PARAGRAPH.CENTER

t_bench = doc.add_table(rows=1, cols=5)
t_bench.alignment = WD_TABLE_ALIGNMENT.CENTER
style_table_header(t_bench, [
    "Chỉ số đánh giá (Evaluation Metrics)",
    "Phương pháp Quy tắc\n(Rule Timeout 15s)",
    "Giai đoạn 1 (Tuần 6–7)\nBaseline Logistic Regression",
    "Giai đoạn 2 (Tuần 8–9)\nHybrid GBDT + Bandit (Đề xuất)",
    "Mức cải thiện\n(GĐ2 so với Rule / GĐ1)"
])

bench_rows = [
    ("Accuracy (Độ chính xác toàn cục)", "71,40%", "86,20%", "88,64%", "+17,24% so với Rule\n(+2,44% so với GĐ1)"),
    ("Precision (Độ chính xác dương tính)", "73,50%", "89,40%", "91,80%", "+18,30% so với Rule\n(+2,40% so với GĐ1)"),
    ("Recall (Độ phủ / Độ nhạy phát hiện bỏ giỏ)", "80,45%", "90,85%", "93,11%", "+12,66% so với Rule\n(+2,26% so với GĐ1)"),
    ("F1-Score (Trung bình điều hòa P & R)", "76,82%", "90,12%", "92,45%", "+15,63% so với Rule\n(+2,33% so với GĐ1)"),
    ("PR-AUC (Diện tích dưới đường cong P-R)", "0,9172", "0,9638", "0,9691", "+5,19% vượt trội\n(+0,0053 so với GĐ1)"),
    ("ROC-AUC (Khả năng phân tách 2 lớp)", "0,7485", "0,8945", "0,9075", "+15,90% vượt trội\n(+0,0130 so với GĐ1)"),
    ("Precision @ Top 20% rủi ro cao nhất", "82,40%", "99,30%", "99,50%", "Độ chuẩn xác gần tuyệt đối"),
    ("Tỷ lệ Voucher phát lãng phí (Waste Rate)", "37,10%", "8,30%", "8,10%", "Tiết kiệm 29,00%\nngân sách khuyến mãi"),
    ("Tỷ lệ chuyển đổi A/B Testing (Uplift)", "45,01% (Control)", "54,80% (+9,79%)", "57,11% (+12,10%)", "Tăng trưởng chuyển đổi\nthuần +12,10%"),
    ("Cơ chế chọn mức ưu đãi & Hot-Reload", "Cố định 1 mức,\nkhông xét chi phí", "Bậc thang tĩnh theo EV,\nnạp tĩnh khi khởi động", "Contextual Bandit 4 mức\n+ Tự động Hot-Reload", "Tối ưu lợi nhuận động\nZero-Downtime MLOps")
]
for r_idx, row_vals in enumerate(bench_rows):
    row = t_bench.add_row()
    bg = "FFFFFF" if r_idx % 2 == 0 else "F4F7FB"
    for c_idx, val in enumerate(row_vals):
        format_cell(
            row.cells[c_idx],
            val,
            bold=(c_idx in (0, 3)),
            size=9.8,
            align=WD_ALIGN_PARAGRAPH.LEFT if c_idx == 0 else WD_ALIGN_PARAGRAPH.CENTER
        )
        set_cell_background(row.cells[c_idx], bg)
        set_cell_margins(row.cells[c_idx], 75, 75, 95, 95)
set_table_borders(t_bench)
anchor_44._p.addprevious(t_bench._tbl)

p_cap_t42 = anchor_44.insert_paragraph_before("Bảng 4.2: Phân rã độ trễ xử lý thời gian thực qua 5 Bolts của Apache Storm Speed Layer")
p_cap_t42.style = doc.styles['Caption']
p_cap_t42.alignment = WD_ALIGN_PARAGRAPH.CENTER

t_lat = doc.add_table(rows=1, cols=4)
t_lat.alignment = WD_TABLE_ALIGNMENT.CENTER
style_table_header(t_lat, ["Thành phần xử lý trong Speed Layer", "Trung vị p50 (ms)", "Phân vị p95 (ms)", "Phân vị p99 (ms)"])

lat_rows = [
    ("1. ParsingBolt (Bóc tách & thẩm định JSON 13 trường)", "0,40 ms", "0,90 ms", "1,50 ms"),
    ("2. FeatureBolt (Trích xuất 20 đặc trưng + Redis Profile)", "1,10 ms", "2,40 ms", "3,80 ms"),
    ("3. ScoringBolt (Suy luận Hybrid GBDT + LogReg In-Process)", "0,04 ms", "0,07 ms", "0,12 ms"),
    ("4. DecisionBolt (Tối ưu EV + Contextual Bandit + A/B)", "0,80 ms", "1,50 ms", "2,40 ms"),
    ("5. NotificationBolt (Xuất bản Redis Pub/Sub & WebSocket)", "1,90 ms", "3,70 ms", "6,30 ms"),
    ("Tổng độ trễ toàn tuyến (End-to-End Speed Layer)", "4,23 ms", "8,56 ms", "14,09 ms")
]
for r_idx, row_vals in enumerate(lat_rows):
    row = t_lat.add_row()
    is_last = (r_idx == len(lat_rows) - 1)
    bg = "E8EEF7" if is_last else ("FFFFFF" if r_idx % 2 == 0 else "F4F7FB")
    for c_idx, val in enumerate(row_vals):
        format_cell(
            row.cells[c_idx],
            val,
            bold=(is_last or c_idx == 0),
            size=10.5,
            align=WD_ALIGN_PARAGRAPH.LEFT if c_idx == 0 else WD_ALIGN_PARAGRAPH.CENTER
        )
        set_cell_background(row.cells[c_idx], bg)
        set_cell_margins(row.cells[c_idx], 85, 85, 110, 110)
set_table_borders(t_lat)
anchor_44._p.addprevious(t_lat._tbl)

# Chèn hình ảnh đường cong PR-AUC / ROC-AUC ngay sau Hình 4.3 (trước Chương 5 orig_p[254])
img_pr = 'd:/D/BigData/clickstream-bigdata/tools/metrics/model_pr_curve.png'
if os.path.exists(img_pr):
    anchor_ch5 = orig_p[254]
    p_img = anchor_ch5.insert_paragraph_before("")
    p_img.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_img.paragraph_format.space_before = Pt(8)
    p_img.paragraph_format.space_after = Pt(4)
    p_img.paragraph_format.first_line_indent = Cm(0)
    p_img.add_run().add_picture(img_pr, width=Inches(5.7))

    p_cap_img = anchor_ch5.insert_paragraph_before("Hình 4.4: Đường cong Precision-Recall (PR-AUC = 0,9691) và đối sánh hiệu năng mô hình trên tập kiểm thử")
    p_cap_img.style = doc.styles['Caption']
    p_cap_img.alignment = WD_ALIGN_PARAGRAPH.CENTER

# ------------------------------------------------------------------------------
# 2.5 BỔ SUNG "TÀI LIỆU THAM KHẢO" & "PHỤ LỤC: HƯỚNG DẪN CÀI ĐẶT VÀ VẬN HÀNH SẢN PHẨM"
# Ở CUỐI BÁO CÁO (SAU orig_p[270]) — ĐÚNG YÊU CẦU MỤC II.2 & II.3 CỦA GIẢNG VIÊN
# ------------------------------------------------------------------------------
p_ref_h1 = doc.add_paragraph("TÀI LIỆU THAM KHẢO")
p_ref_h1.style = doc.styles['Heading 1']

refs = [
    "[1] Marz, N., & Warren, J. (2015). Big Data: Principles and best practices of scalable real-time data systems. Manning Publications.",
    "[2] Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., ... & Stoica, I. (2016). Apache Spark: A unified engine for big data processing. Communications of the ACM, 59(11), 56-65.",
    "[3] Kreps, J., Narkhede, N., & Rao, J. (2011). Kafka: A distributed messaging system for log processing. In Proceedings of the NetDB (Vol. 11, pp. 1-7).",
    "[4] Toshniwal, A., Taneja, S., Shukla, A., Ramasamy, K., Patel, J. M., Kulkarni, S., ... & Ryaboy, V. (2014). Storm @ Twitter. In Proceedings of the 2014 ACM SIGMOD International Conference on Management of Data (pp. 147-156).",
    "[5] Friedman, J. H. (2001). Greedy function approximation: A gradient boosting machine. Annals of Statistics, 29(5), 1189-1232.",
    "[6] Chapelle, O., & Li, L. (2011). An empirical evaluation of Thompson Sampling. Advances in Neural Information Processing Systems (NeurIPS), 24, 2249-2257.",
    "[7] Khoa Công nghệ Thông tin – Trường Đại học Công Thương TP.HCM (2026). Tài liệu hướng dẫn và Kế hoạch thực hiện Đồ án môn học Nhập môn Big Data."
]
for ref_txt in refs:
    p_r = doc.add_paragraph()
    set_p_text(p_r, ref_txt, first_indent_cm=0)

p_app_h1 = doc.add_paragraph("PHỤ LỤC: HƯỚNG DẪN CÀI ĐẶT VÀ VẬN HÀNH SẢN PHẨM")
p_app_h1.style = doc.styles['Heading 1']

appendix_steps = [
    ("1. Yêu cầu môi trường hệ thống: ",
     "Máy tính cài đặt hệ điều hành Windows 10/11 (64-bit), bộ nhớ RAM tối thiểu 8 GB; đã cài đặt Java OpenJDK 11+, Apache Maven 3.8+, Node.js 18+, Python 3.9+ (kèm thư viện pyspark, scikit-learn, numpy, redis) và dịch vụ Redis Server (cổng 6379)."),
    ("2. Cấu trúc thư mục mã nguồn đóng gói: ",
     "Toàn bộ mã nguồn đồ án được đóng gói tại thư mục clickstream-bigdata/ gồm: storm-topology/ (mã nguồn Java 5 Bolts của Apache Storm), batch-spark/ (kịch bản làm sạch dữ liệu và tổng hợp Batch bằng PySpark DataFrame), web-realtime/ (máy chủ Node.js Express, Socket.io, giao diện cửa hàng Đức Huy Tech và Dashboard trực quan hóa), models/ (tệp trọng số scoring_model.json và lịch sử MLflow Registry), và tools/ (bộ sinh dữ liệu session_sim.py, kịch bản huấn luyện train_model.py, đồng bộ Lakehouse lakehouse_sync.py)."),
    ("3. Khởi chạy tự động toàn bộ hệ thống chỉ với 1 lệnh (One-Click Deployment): ",
     "Mở cửa sổ dòng lệnh PowerShell tại thư mục gốc clickstream-bigdata/ và thực thi lệnh .\\start_all.bat. Tập lệnh sẽ tự động khởi động tuần tự 6 dịch vụ: (1) Redis Serving Layer, (2) Apache Kafka 3.9.1 ở chế độ KRaft, (3) Khởi tạo dữ liệu lịch sử & huấn luyện mô hình nếu chưa có, (4) Biên dịch và chạy Apache Storm ClickstreamTopology 5 Bolts, (5) Khởi động Web Server Đức Huy Tech tại cổng 3000, và (6) Chạy tiến trình đồng bộ Batch Data Lakehouse."),
    ("4. Địa chỉ truy cập và Kịch bản kiểm thử trực tiếp (Live Demo): ",
     "Truy cập cửa hàng thương mại điện tử Đức Huy Tech (TDH) tại địa chỉ http://localhost:3000 để trải nghiệm Đăng ký/Đăng nhập tài khoản, Xem chi tiết sản phẩm, Chọn số lượng mua và kích hoạt 4 kịch bản khách hàng (Buyer, Hesitant Abandoner, 3D Explorer, Silent Abandoner). Truy cập trang Dashboard báo cáo thực nghiệm tại http://localhost:3000/benchmark_charts.html để quan sát mô hình 3D Topology, bảng đối sánh Giai đoạn 1 vs Giai đoạn 2 và kiểm thử tính năng Auto-Retrain & Hot-Reload.")
]
for bold_pre, body_txt in appendix_steps:
    p_a = doc.add_paragraph()
    set_p_text(p_a, body_txt, bold_prefix=bold_pre, first_indent_cm=0)


# ==============================================================================
# BƯỚC 3: CHUẨN HÓA ĐỊNH DẠNG TOÀN BỘ VĂN BẢN (CĂN LỀ, FONT, GIÃN DÒNG, BẢNG BIỂU)
# ==============================================================================
print("--- Bước 3: Chuẩn hóa Căn lề trang A4, Căn đều Justify, Thụt đầu dòng & Hệ thống Tiêu đề ---")

# 3.1 Căn lề trang giấy chuẩn Đồ án Đại học (Khổ A4: Trái 3.0cm, Phải 2.0cm, Trên 2.5cm, Dưới 2.0cm)
for sec in doc.sections:
    sec.page_width = Cm(21.0)
    sec.page_height = Cm(29.7)
    sec.top_margin = Cm(2.5)
    sec.bottom_margin = Cm(2.0)
    sec.left_margin = Cm(3.0)
    sec.right_margin = Cm(2.0)

# 3.2 Định dạng lại Bảng Danh mục Từ viết tắt (nằm sau Mục lục — tìm bảng có chứa chữ "HDFS" hoặc "Kafka")
for tbl in doc.tables:
    first_cell_txt = tbl.rows[0].cells[0].text.strip()
    if "Từ viết tắt" in first_cell_txt or (len(tbl.rows) > 1 and "HDFS" in tbl.rows[1].cells[0].text):
        t_abbr = tbl
        extra_abbrs = [
            ("CLO", "Course Learning Outcomes", "Chuẩn đầu ra học phần Nhập môn Big Data"),
            ("EV", "Expected Value", "Giá trị lợi ích kinh tế kỳ vọng của quyết định phát mã ưu đãi"),
            ("GBDT", "Gradient Boosted Decision Trees", "Mô hình rừng cây quyết định tăng cường độ dốc"),
            ("KRaft", "Kafka Raft Metadata Mode", "Cơ chế đồng thuận phân tán nội tại của Kafka thay thế Zookeeper"),
            ("MAB", "Contextual Multi-Armed Bandit", "Thuật toán băng cướp đa tay tối ưu hóa lựa chọn ưu đãi theo ngữ cảnh"),
            ("PR-AUC", "Precision-Recall Area Under Curve", "Diện tích dưới đường cong Độ chính xác - Độ phủ"),
            ("PSI", "Population Stability Index", "Chỉ số đo lường mức độ trôi phân phối dữ liệu theo thời gian")
        ]
        style_table_header(t_abbr, ["Từ viết tắt", "Thuật ngữ tiếng Anh", "Giải nghĩa tiếng Việt"])
        for row_idx in range(1, len(t_abbr.rows)):
            r_cells = t_abbr.rows[row_idx].cells
            bg = "FFFFFF" if row_idx % 2 == 1 else "F4F7FB"
            format_cell(r_cells[0], r_cells[0].text.strip(), bold=True, size=10.5, align=WD_ALIGN_PARAGRAPH.CENTER)
            format_cell(r_cells[1], r_cells[1].text.strip(), italic=True, size=10.5, align=WD_ALIGN_PARAGRAPH.LEFT)
            format_cell(r_cells[2], r_cells[2].text.strip(), size=10.5, align=WD_ALIGN_PARAGRAPH.JUSTIFY)
            for c in r_cells:
                set_cell_background(c, bg)
                set_cell_margins(c, 80, 80, 120, 120)

        for abbr, eng, vie in extra_abbrs:
            row = t_abbr.add_row()
            row_idx = len(t_abbr.rows) - 1
            bg = "FFFFFF" if row_idx % 2 == 1 else "F4F7FB"
            format_cell(row.cells[0], abbr, bold=True, size=10.5, align=WD_ALIGN_PARAGRAPH.CENTER)
            format_cell(row.cells[1], eng, italic=True, size=10.5, align=WD_ALIGN_PARAGRAPH.LEFT)
            format_cell(row.cells[2], vie, size=10.5, align=WD_ALIGN_PARAGRAPH.JUSTIFY)
            for c in row.cells:
                set_cell_background(c, bg)
                set_cell_margins(c, 80, 80, 120, 120)
        set_table_borders(t_abbr)
        break

# 3.3 Chuẩn hóa từng đoạn văn từ sau Trang bìa
cover_done = False
in_main_body = False

for i, p in enumerate(doc.paragraphs):
    txt = p.text.strip()
    style_name = p.style.name if p.style else "Normal"

    # Giữ nguyên bố cục Trang bìa (cho đến dòng TP. HỒ CHÍ MINH – NĂM 2026)
    if not cover_done:
        for r in p.runs:
            r.font.name = 'Times New Roman'
        if "TP. HỒ CHÍ MINH" in txt:
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            cover_done = True
        elif i in (15, 16, 17, 18):
            p.alignment = WD_ALIGN_PARAGRAPH.LEFT
            p.paragraph_format.left_indent = Cm(3.5)
            p.paragraph_format.space_before = Pt(3)
            p.paragraph_format.space_after = Pt(3)
            for r in p.runs:
                r.font.size = Pt(13)
                r.font.bold = True
        elif i == 7:
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            for r in p.runs:
                r.font.size = Pt(16)
                r.font.bold = True
        elif i == 11:
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            for r in p.runs:
                r.font.size = Pt(15)
                r.font.bold = True
                r.font.color.rgb = RGBColor(0x1F, 0x49, 0x7D)
        continue

    if txt in ("MỞ ĐẦU", "LỊCH LÀM VIỆC NHÓM TRONG HÀNG TUẦN (KẾ HOẠCH 10 TUẦN)"):
        in_main_body = True

    # Nếu đoạn văn chứa hình ảnh: luôn căn giữa, không thụt đầu dòng
    if has_image(p):
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.paragraph_format.first_line_indent = Cm(0)
        p.paragraph_format.space_before = Pt(8)
        p.paragraph_format.space_after = Pt(4)
        continue

    # Bỏ qua các đoạn trống thừa
    if not txt:
        p.paragraph_format.space_before = Pt(0)
        p.paragraph_format.space_after = Pt(0)
        continue

    # Định dạng Heading 1 (Tên Chương / Mục lớn)
    if style_name == "Heading 1":
        is_chapter = any(k in txt for k in ["TỔNG QUAN", "CƠ SỞ", "PHÂN TÍCH", "THỰC NGHIỆM", "KẾT LUẬN", "TÀI LIỆU THAM KHẢO", "PHỤ LỤC"])
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT if is_chapter else WD_ALIGN_PARAGRAPH.CENTER
        p.paragraph_format.first_line_indent = Cm(0)
        p.paragraph_format.space_before = Pt(14)
        p.paragraph_format.space_after = Pt(8)
        p.paragraph_format.line_spacing = 1.3
        p.paragraph_format.keep_with_next = True
        for r in p.runs:
            r.font.name = 'Times New Roman'
            r.font.size = Pt(14.5 if not is_chapter else 15)
            r.font.bold = True
            r.font.color.rgb = RGBColor(0x1F, 0x49, 0x7D)

    # Định dạng Heading 2 (1.1, 1.2, ..., 5.2)
    elif style_name == "Heading 2":
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        p.paragraph_format.first_line_indent = Cm(0)
        p.paragraph_format.space_before = Pt(11)
        p.paragraph_format.space_after = Pt(6)
        p.paragraph_format.line_spacing = 1.3
        p.paragraph_format.keep_with_next = True
        for r in p.runs:
            r.font.name = 'Times New Roman'
            r.font.size = Pt(13.5)
            r.font.bold = True
            r.font.color.rgb = RGBColor(0x1F, 0x49, 0x7D)

    # Định dạng Heading 3 (3.4.1, 3.4.2, ...)
    elif style_name == "Heading 3":
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        p.paragraph_format.first_line_indent = Cm(0)
        p.paragraph_format.space_before = Pt(8)
        p.paragraph_format.space_after = Pt(4)
        p.paragraph_format.line_spacing = 1.3
        p.paragraph_format.keep_with_next = True
        for r in p.runs:
            r.font.name = 'Times New Roman'
            r.font.size = Pt(13)
            r.font.bold = True
            r.font.italic = True
            r.font.color.rgb = RGBColor(0x1F, 0x49, 0x7D)

    # Định dạng Chú thích Hình / Bảng (Caption)
    elif style_name == "Caption" or txt.startswith("Hình ") or txt.startswith("Bảng "):
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER if (txt.startswith("Hình ") or txt.startswith("Bảng 1.") or txt.startswith("Bảng 3.") or txt.startswith("Bảng 4.")) else WD_ALIGN_PARAGRAPH.LEFT
        p.paragraph_format.first_line_indent = Cm(0)
        p.paragraph_format.space_before = Pt(6)
        p.paragraph_format.space_after = Pt(8)
        p.paragraph_format.line_spacing = 1.25
        for r in p.runs:
            r.font.name = 'Times New Roman'
            r.font.size = Pt(11.5)
            r.font.bold = True
            r.font.italic = (txt.startswith("Hình ") or txt.startswith("Bảng 1.") or txt.startswith("Bảng 3.") or txt.startswith("Bảng 4."))
            r.font.color.rgb = RGBColor(0x1F, 0x49, 0x7D)

    # Định dạng Khối JSON Code
    elif txt.startswith("{") and "event_id" in txt:
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        p.paragraph_format.first_line_indent = Cm(0)
        p.paragraph_format.left_indent = Cm(1.0)
        p.paragraph_format.line_spacing = 1.15
        p.paragraph_format.space_before = Pt(6)
        p.paragraph_format.space_after = Pt(8)

    # Định dạng Danh sách (List Paragraph)
    elif style_name == "List Paragraph":
        p.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
        p.paragraph_format.line_spacing = 1.35
        p.paragraph_format.space_before = Pt(2)
        p.paragraph_format.space_after = Pt(4)
        for r in p.runs:
            r.font.name = 'Times New Roman'
            r.font.size = Pt(13)
            r.font.color.rgb = RGBColor(0, 0, 0)

    # Định dạng Đoạn văn nội dung chuẩn (Normal)
    elif in_main_body:
        p.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
        p.paragraph_format.line_spacing = 1.35
        p.paragraph_format.space_before = Pt(3)
        p.paragraph_format.space_after = Pt(6)
        if not txt.endswith(":") and not txt.startswith("["):
            p.paragraph_format.first_line_indent = Cm(1.0)
        else:
            p.paragraph_format.first_line_indent = Cm(0)
        for r in p.runs:
            r.font.name = 'Times New Roman'
            r.font.size = Pt(13)
            r.font.color.rgb = RGBColor(0, 0, 0)


# ==============================================================================
# BƯỚC 4: LƯU FILE WORD RA CẢ 2 ĐƯỜNG DẪN
# ==============================================================================
DOCX_DST_1 = 'd:/D/BigData/Big Data _ Phân tích luồng tương tác (Clickstream) và kích hoạt ưu đãi_cảnh báo thời gian thực.docx'
DOCX_DST_2 = 'd:/D/Big Data _ Phân tích luồng tương tác (Clickstream) và kích hoạt ưu đãi_cảnh báo thời gian thực.docx'

doc.save(DOCX_DST_1)
print(f"Đã lưu báo cáo chuẩn hóa tại: {DOCX_DST_1} ({os.path.getsize(DOCX_DST_1):,} bytes)")

try:
    doc.save(DOCX_DST_2)
    print(f"Đã đồng bộ bản sao tại: {DOCX_DST_2}")
except PermissionError:
    alt_dst = 'd:/D/Big Data _ Phân tích luồng tương tác (Clickstream) và kích hoạt ưu đãi_cảnh báo thời gian thực_UPDATED.docx'
    doc.save(alt_dst)
    print(f"File gốc ở D:/D đang mở trong Word nên đã lưu bản mới tại: {alt_dst}")

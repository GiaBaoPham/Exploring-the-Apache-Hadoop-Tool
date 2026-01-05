#!/bin/bash
echo "=== BẮT ĐẦU XỬ LÝ 25 TRIỆU DÒNG RATING BẰNG HADOOP ==="
echo "1. Top 10 phim được rating nhiều nhất"
hadoop jar ../jars/top10_count.jar Top10ByCount

echo "2. Top 10 phim có điểm trung bình cao nhất (≥1000 lượt)"
hadoop jar ../jars/top10_avg.jar Top10HighestRated

echo "3. Phân bố rating từ 0.5 → 5.0"
hadoop jar ../jars/distribution.jar RatingDistribution

# echo "4. User khó tính nhất (điểm trung bình thp nhất)"
# hadoop jar ../jars/strictest.jar StrictestUser

# echo "5. Top 20 cặp phim hay được rating cnnnnnnnnng nhau (co-occurrence)"
# hadoop jar ../jars/cooccur.jar MovieCooccurrence

echo "=== HOÀN TẤT! Xem kết quả bằng lệnh: ./view_results.sh ==="

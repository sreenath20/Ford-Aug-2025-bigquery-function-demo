package gcfv2;

import com.google.cloud.bigquery.*;
import com.google.cloud.functions.HttpFunction;
import com.google.cloud.functions.HttpRequest;
import com.google.cloud.functions.HttpResponse;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.BufferedWriter;
import java.util.*;

public class BigQueryMonthlyRevenueFunction implements HttpFunction {

    private final BigQuery bigquery = BigQueryOptions.getDefaultInstance().getService();
    private final Gson gson = new GsonBuilder().setPrettyPrinting().create();

    @Override
    public void service(HttpRequest request, HttpResponse response) throws Exception {
        response.appendHeader("Content-Type", "application/json");
        response.appendHeader("Access-Control-Allow-Origin", "*");

        // Read query params
        String project = request.getFirstQueryParameter("project").orElse(BigQueryOptions.getDefaultInstance().getProjectId());
        String dataset = request.getFirstQueryParameter("dataset").orElse("your_dataset");
        String table = request.getFirstQueryParameter("table").orElse("sales_transactions");

        String tableRef = String.format("`%s.%s.%s`", project, dataset, table);

        // SQL for monthly revenue
        String sql = String.format("""
            SELECT 
              FORMAT_DATE('%%Y-%%m', order_date) AS order_month,
              ROUND(SUM(total_price), 2) AS revenue
            FROM %s
            GROUP BY order_month
            ORDER BY order_month;
        """, tableRef);

        QueryJobConfiguration queryConfig = QueryJobConfiguration.newBuilder(sql)
                .setUseLegacySql(false)
                .build();

        TableResult result = bigquery.query(queryConfig);

        List<Map<String, Object>> records = new ArrayList<>();
        for (FieldValueList row : result.iterateAll()) {
            Map<String, Object> record = new LinkedHashMap<>();
            record.put("order_month", row.get("order_month").getStringValue());
            record.put("revenue", row.get("revenue").getDoubleValue());
            records.add(record);
        }

        // Output JSON
        BufferedWriter writer = response.getWriter();
        writer.write(gson.toJson(records));
    }
}
const mysql = require("mysql");
const express = require("express");
const cors = require("cors");
const mqtt = require("mqtt");
const swagger = require("swagger-ui-express");
const swaggerJSDoc = require("swagger-jsdoc");
const YAML = require("yamljs");

const app = express();
const PORT = 8081;
const client = mqtt.connect("mqtt://172.20.10.3");

const MQTT_TOPIC = "iot_project";
const MQTT_REQUEST = "iot_project_request";
const MQTT_UPDATE = "iot_project_update";

let dataSensor = [];
let actionHistory = [];

// Allow cross-origin requests from the frontend app
app.use(
  cors({
    origin: "http://localhost:3001",
    methods: "GET,HEAD,PUT,PATCH,POST,DELETE",
    credentials: true,
  })
);

app.use(express.json());

// Create a connection to the database
const db = mysql.createConnection({
  host: "localhost",
  user: "root",
  password: "MatKhauMoi123!",
  database: "iot_project", ///////////////chỉnh
  port: "3306",
});

// Format time from Date() to "YY:MM:DD hh:mm:ss"
function getFormattedTime() {
  const now = new Date();
  return `${now.getFullYear()}/${String(now.getMonth() + 1).padStart(
    2,
    "0"
  )}/${String(now.getDate()).padStart(2, "0")} ${String(
    now.getHours()
  ).padStart(2, "0")}:${String(now.getMinutes()).padStart(2, "0")}:${String(
    now.getSeconds()
  ).padStart(2, "0")}`;
}

client.on("connect", () => {
  client.subscribe(MQTT_TOPIC, (err) => {
    if (err) {
      console.log(err);
    }
  });
});

client.on("message", (topic, message) => {
  if (topic === MQTT_TOPIC) {
    let data;
    try {
      data = JSON.parse(message);
    } catch (error) {
      console.error("Failed to parse MQTT message as JSON:", error);
      return;
    }

    if (data.temperature !== undefined)
      data.temperature = parseFloat(data.temperature.toFixed(1));
    if (data.humidity !== undefined)
      data.humidity = parseFloat(data.humidity.toFixed(1));
    if (data.lux !== undefined) data.lux = parseFloat(data.lux.toFixed(1));

    data.date = getFormattedTime();

    const sql =
      "INSERT INTO data_sensor (temperature, humidity, lux, date, fan, light, ac) VALUES (?)";
    const values = [
      data.temperature,
      data.humidity,
      data.lux,
      data.date,
      data.fan,
      data.light,
      data.ac,
    ];

    db.query(sql, [values], (err) => {
      if (err) {
        console.error("Error inserting data into database:", err);
      } else {
        // console.log("Data inserted into database:", data);
      }
    });
  }
});

// Get status data from ESP32
app.get("/status", (req, res) => {
  db.query(
    "SELECT fan, light, ac, temperature, humidity, lux FROM data_sensor ORDER BY id DESC LIMIT 7;",
    (err, result) => {
      if (err) {
        console.error("Error executing SQL query:", err);
        return res.status(500).json({ error: "Error executing SQL query" });
      }

      const data = result.map((row) => {
        return {
          fan: row.fan,
          light: row.light,
          ac: row.ac,
          temperature: row.temperature,
          humidity: row.humidity,
          lux: row.lux,
        };
      });

      return res.json(data);
    }
  );
});

// Get data from the database for data sensor
app.get("/data_sensor", (req, res) => {
  const sql = "SELECT * FROM data_sensor ORDER BY id DESC";
  db.query(sql, (err, result) => {
    if (err) {
      console.error("Error executing SQL query:", err);
      return res.status(500).json({ error: "Error executing SQL query" });
    }

    const data = result.map((row) => {
      const dateObj = new Date(row.date);
      const formattedDate = `${dateObj.getUTCFullYear()}-${String(
        dateObj.getUTCMonth() + 1
      ).padStart(2, "0")}-${String(dateObj.getUTCDate()).padStart(
        2,
        "0"
      )} ${String(dateObj.getUTCHours()).padStart(2, "0")}:${String(
        dateObj.getUTCMinutes()
      ).padStart(2, "0")}:${String(dateObj.getUTCSeconds()).padStart(2, "0")}`;

      return {
        id: row.id,
        temperature: row.temperature,
        humidity: row.humidity,
        lux: row.lux,
        date: formattedDate,
      };
    });

    return res.json(data);
  });
});

// Get data from the database for action history
app.get("/action_history", (req, res) => {
  const sql = "SELECT * FROM action_history ORDER BY id DESC";
  db.query(sql, (err, result) => {
    if (err) {
      console.error("Error executing SQL query:", err);
      return res.status(500).json({ error: "Error executing SQL query" });
    }

    const data = result.map((row) => {
      const dateObj = new Date(row.date);
      const formattedDate = `${dateObj.getUTCFullYear()}-${String(
        dateObj.getUTCMonth() + 1
      ).padStart(2, "0")}-${String(dateObj.getUTCDate()).padStart(
        2,
        "0"
      )} ${String(dateObj.getUTCHours()).padStart(2, "0")}:${String(
        dateObj.getUTCMinutes()
      ).padStart(2, "0")}:${String(dateObj.getUTCSeconds()).padStart(2, "0")}`;

      return {
        id: row.id,
        device: row.device,
        action: row.action,
        date: formattedDate,
      };
    });

    return res.json(data);
  });
});

app.post("/actiondata", async (req, res) => {
  const { device, action } = req.body;

  try {
    await new Promise((resolve, reject) => {
      client.subscribe(MQTT_UPDATE, (err) => {
        if (err) {
          console.error("Failed to subscribe to MQTT topic:", err);
          return reject(new Error("Failed to subscribe to MQTT topic"));
        }
        resolve();
      });
    });

    client.publish(MQTT_REQUEST, JSON.stringify({ device, action }), (err) => {
      if (err) {
        console.error("Failed to send data to MQTT Broker:", err);
        return res
          .status(500)
          .json({ error: "Failed to send action data to MQTT" });
      }
      console.log(
        "Action data sent to MQTT:",
        JSON.stringify({ device, action })
      );
    });

    const timeout = setTimeout(() => {
      console.error("Timeout waiting for MQTT response");
      client.unsubscribe(MQTT_UPDATE);
      client.removeListener("message", handleMessage);
      return res
        .status(500)
        .json({ error: "Timeout waiting for MQTT response" });
    }, 10000); // 10 seconds timeout

    const handleMessage = (topic, message) => {
      if (topic === MQTT_UPDATE) {
        clearTimeout(timeout);
        client.unsubscribe(MQTT_UPDATE);
        client.removeListener("message", handleMessage);

        try {
          const data = JSON.parse(message);
          const { device: responseDevice, action: responseAction } = data;
          if (responseDevice === device && responseAction === action) {
            const dev =
              device === "light"
                ? "Đèn"
                : device === "fan"
                ? "Quạt"
                : "Điều hoà";
            const act = action === "on" ? "Bật" : "Tắt";
            const sql =
              "INSERT INTO action_history (device, action, date) VALUES (?)";
            const values = [dev, act, getFormattedTime()];

            db.query(sql, [values], (err) => {
              if (err) {
                console.error(
                  "Error inserting action history into database:",
                  err
                );
              } else {
                console.log("Action history inserted into database:", {
                  device,
                  action,
                });
              }
            });
            return res.json({ device: responseDevice, action: responseAction });
          }
        } catch (error) {
          console.error("Failed to parse MQTT response:", error);
          return res
            .status(500)
            .json({ error: "Failed to parse MQTT response" });
        }
      }
    };

    client.on("message", handleMessage);
  } catch (err) {
    return res.status(500).json({ error: err.message });
  }
});

/* =========================
   SEARCH HELPERS (ĐÃ CHỈNH)
========================= */
// Chấp nhận YYYY-MM-DD | YYYY-MM-DD HH:mm | YYYY-MM-DD HH:mm:ss
const isDate = (s) => {
  return (
    /^\d{4}-\d{2}-\d{2}$/.test(s) ||
    /^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}$/.test(s) ||
    /^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}$/.test(s)
  );
};

// =========================
// Sensor search (ĐÃ CHỈNH)
// =========================
app.get("/sensor_search", (req, res) => {
  let {
    parameterFilter,
    dateFilter,
    searchTerm,
    pageSize = 10,
    currentPage = 1,
  } = req.query;

  const tmp = String(searchTerm || "").trim();

  let baseQuery = "SELECT * FROM data_sensor";
  let countQuery = "SELECT COUNT(*) AS total FROM data_sensor";

  // Gom tất cả điều kiện vào mảng để ghép WHERE ... AND ...
  const wheres = [];
  const whereParams = [];

  // -------------------------
  // Search term logic
  // -------------------------
  if (tmp) {
    if (isDate(tmp)) {
      // YYYY-MM-DD HH:mm:ss -> match chính xác
      if (/^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}$/.test(tmp)) {
        wheres.push(`date = ?`);
        whereParams.push(tmp);
      }
      // YYYY-MM-DD HH:mm -> BỎ GIÂY, match cả phút (00..59)  ✅
      else if (/^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}$/.test(tmp)) {
        wheres.push(`date BETWEEN ? AND ?`);
        whereParams.push(`${tmp}:00`, `${tmp}:59`);
      }
      // YYYY-MM-DD -> match cả ngày
      else if (/^\d{4}-\d{2}-\d{2}$/.test(tmp)) {
        wheres.push(`date >= ? AND date <= ?`);
        whereParams.push(`${tmp} 00:00:00`, `${tmp} 23:59:59`);
      } else {
        // fallback
        wheres.push(`date LIKE ?`);
        whereParams.push(`${tmp}%`);
      }
    } else if (parameterFilter) {
      if (parameterFilter === "temp") {
        wheres.push(`ROUND(temperature, 1) = ?`);
        whereParams.push(Number(tmp));
      } else if (parameterFilter === "humidity") {
        wheres.push(`humidity = ?`);
        whereParams.push(Number(tmp));
      } else if (parameterFilter === "lux") {
        wheres.push(`ROUND(lux, 1) = ?`);
        whereParams.push(Number(tmp));
      }
    } else {
      // không có filter, chỉ search trực tiếp theo 3 chỉ số
      wheres.push(
        `(ROUND(temperature,1) = ? OR humidity = ? OR ROUND(lux,1) = ?)`
      );
      const num = Number(tmp);
      whereParams.push(num, num, num);
    }
  }

  // -------------------------
  // Date filter logic (lọc theo ngày)
  // -------------------------
  if (dateFilter) {
    wheres.push(`date >= ? AND date <= ?`);
    whereParams.push(`${dateFilter} 00:00:00`, `${dateFilter} 23:59:59`);
  }

  // -------------------------
  // Build query + pagination
  // -------------------------
  const whereClause = wheres.length ? ` WHERE ${wheres.join(" AND ")}` : "";
  const limit = parseInt(pageSize, 10);
  const offset = (parseInt(currentPage, 10) - 1) * limit;

  const finalCountQuery = countQuery + whereClause;
  const finalDataQuery =
    baseQuery + whereClause + " ORDER BY id DESC LIMIT ? OFFSET ?";

  console.log("COUNT:", finalCountQuery, whereParams);
  console.log("DATA:", finalDataQuery, [...whereParams, limit, offset]);

  // -------------------------
  // Query DB
  // -------------------------
  db.query(finalCountQuery, whereParams, (err, countResult) => {
    if (err) {
      console.error("Error executing count query:", err);
      return res.status(500).json({ error: "Error executing count query" });
    }

    const totalRows = countResult[0]?.total || 0;

    db.query(finalDataQuery, [...whereParams, limit, offset], (err, result) => {
      if (err) {
        console.error("Error executing SQL query:", err);
        return res.status(500).json({ error: "Error executing SQL query" });
      }

      const data = result.map((row) => {
        const dateObj = new Date(row.date + "Z");
        const formattedDate = `${dateObj.getUTCFullYear()}-${String(
          dateObj.getUTCMonth() + 1
        ).padStart(2, "0")}-${String(dateObj.getUTCDate()).padStart(
          2,
          "0"
        )} ${String(dateObj.getUTCHours()).padStart(2, "0")}:${String(
          dateObj.getUTCMinutes()
        ).padStart(2, "0")}:${String(dateObj.getUTCSeconds()).padStart(
          2,
          "0"
        )}`;

        return {
          id: row.id,
          temperature: row.temperature,
          humidity: row.humidity,
          lux: row.lux,
          date: formattedDate,
        };
      });

      return res.json({ data, totalRows, pageSize: limit });
    });
  });
});

// =========================
// Action History search (ĐÃ SỬA LẠI)
// =========================
app.get("/history_search", (req, res) => {
  let {
    deviceFilter,
    actionFilter,
    dateFilter,
    searchTerm,
    pageSize = 10,
    currentPage = 1,
  } = req.query;

  const tmp = String(searchTerm || "").trim();

  let baseQuery = "SELECT * FROM action_history";
  let countQuery = "SELECT COUNT(*) AS total FROM action_history";

  // Gom tất cả điều kiện vào mảng để ghép WHERE ... AND ...
  const wheres = [];
  const whereParams = [];

  // -------------------------
  // Search term logic
  // -------------------------
  if (tmp) {
    if (isDate(tmp)) {
      // YYYY-MM-DD HH:mm:ss -> match chính xác
      if (/^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}$/.test(tmp)) {
        wheres.push(`date = ?`);
        whereParams.push(tmp);
      }
      // YYYY-MM-DD HH:mm -> BỎ GIÂY, match cả phút (00..59)
      else if (/^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}$/.test(tmp)) {
        wheres.push(`date BETWEEN ? AND ?`);
        whereParams.push(`${tmp}:00`, `${tmp}:59`);
      }
      // YYYY-MM-DD -> match cả ngày
      else if (/^\d{4}-\d{2}-\d{2}$/.test(tmp)) {
        wheres.push(`date >= ? AND date <= ?`);
        whereParams.push(`${tmp} 00:00:00`, `${tmp} 23:59:59`);
      } else {
        // fallback
        wheres.push(`date LIKE ?`);
        whereParams.push(`${tmp}%`);
      }
    } else {
      // Tìm kiếm theo device hoặc action
      wheres.push(`(device LIKE ? OR action LIKE ?)`);
      whereParams.push(`%${tmp}%`, `%${tmp}%`);
    }
  }

  // -------------------------
  // Device filter logic
  // -------------------------
  if (deviceFilter && deviceFilter !== "undefined") {
    let deviceName = "";
    if (deviceFilter === "đèn") deviceName = "Đèn";
    else if (deviceFilter === "điều hoà") deviceName = "Điều hoà";
    else if (deviceFilter === "quạt") deviceName = "Quạt";

    if (deviceName) {
      wheres.push(`device = ?`);
      whereParams.push(deviceName);
    }
  }

  // -------------------------
  // Action filter logic (THÊM MỚI)
  // -------------------------
  if (actionFilter && actionFilter !== "undefined") {
    let actionName = "";
    if (actionFilter === "bật" || actionFilter === "on") actionName = "Bật";
    else if (actionFilter === "tắt" || actionFilter === "off")
      actionName = "Tắt";

    if (actionName) {
      wheres.push(`action = ?`);
      whereParams.push(actionName);
    }
  }

  // -------------------------
  // Date filter logic (lọc theo ngày)
  // -------------------------
  if (dateFilter && dateFilter !== "undefined") {
    wheres.push(`date >= ? AND date <= ?`);
    whereParams.push(`${dateFilter} 00:00:00`, `${dateFilter} 23:59:59`);
  }

  // -------------------------
  // Build query + pagination
  // -------------------------
  const whereClause = wheres.length ? ` WHERE ${wheres.join(" AND ")}` : "";
  const limit = parseInt(pageSize, 10);
  const offset = (parseInt(currentPage, 10) - 1) * limit;

  const finalCountQuery = countQuery + whereClause;
  const finalDataQuery =
    baseQuery + whereClause + " ORDER BY id DESC LIMIT ? OFFSET ?";

  console.log("COUNT:", finalCountQuery, whereParams);
  console.log("DATA:", finalDataQuery, [...whereParams, limit, offset]);

  // -------------------------
  // Query DB
  // -------------------------
  db.query(finalCountQuery, whereParams, (err, countResult) => {
    if (err) {
      console.error("Error executing count query:", err);
      return res.status(500).json({ error: "Error executing count query" });
    }

    const totalRows = countResult[0]?.total || 0;

    db.query(finalDataQuery, [...whereParams, limit, offset], (err, result) => {
      if (err) {
        console.error("Error executing SQL query:", err);
        return res.status(500).json({ error: "Error executing SQL query" });
      }

      const data = result.map((row) => {
        const dateObj = new Date(row.date + "Z");
        const formattedDate = `${dateObj.getUTCFullYear()}-${String(
          dateObj.getUTCMonth() + 1
        ).padStart(2, "0")}-${String(dateObj.getUTCDate()).padStart(
          2,
          "0"
        )} ${String(dateObj.getUTCHours()).padStart(2, "0")}:${String(
          dateObj.getUTCMinutes()
        ).padStart(2, "0")}:${String(dateObj.getUTCSeconds()).padStart(
          2,
          "0"
        )}`;

        return {
          id: row.id,
          device: row.device,
          action: row.action,
          date: formattedDate,
        };
      });

      actionHistory = data;
      return res.json({ data, totalRows, pageSize: limit });
    });
  });
});

app.get("/sort_sensor", (req, res) => {
  const { column, sort } = req.query;
  console.log(req.query);
  if (!dataSensor.length) {
    res.status(400).json({ error: "No data to sort" });
  }

  const sortedData = dataSensor.sort((a, b) => {
    if (sort === "asc") {
      return a[column] > b[column] ? 1 : -1;
    } else {
      return a[column] < b[column] ? 1 : -1;
    }
  });
  res.json(sortedData);
});

app.get("/sort_history", (req, res) => {
  const { column, sort } = req.query;
  console.log(req.query);
  if (!actionHistory.length) {
    res.status(400).json({ error: "No data to sort" });
  }

  const sortedData = actionHistory.sort((a, b) => {
    if (sort === "asc") {
      return a[column] > b[column] ? 1 : -1;
    } else {
      return a[column] < b[column] ? 1 : -1;
    }
  });
  res.json(sortedData);
});

const swaggerDocument = YAML.load("./apidocs.yaml");
app.use("/api-docs", swagger.serve, swagger.setup(swaggerDocument));

app.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});

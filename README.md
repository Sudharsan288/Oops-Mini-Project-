# Oops-Mini-Project-
FILE: Train.java
package com.tracker.model;

import java.util.Objects;

public class Train {
    private final String id; // unique train id
    private String name;

    public Train(String id, String name) {
        this.id = Objects.requireNonNull(id);
        this.name = name;
    }

    public String getId() { return id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    @Override
    public String toString() {
        return id + " - " + name;
    }
}

FILE: ScheduleEntry.java
package com.tracker.model;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Objects;

public class ScheduleEntry {
    private final long id;
    private final String trainId;
    private final String station;
    private final LocalDate date;
    private final LocalTime arrival;
    private final LocalTime departure;

    public ScheduleEntry(long id, String trainId, String station, LocalDate date, LocalTime arrival, LocalTime departure) {
        this.id = id;
        this.trainId = Objects.requireNonNull(trainId);
        this.station = Objects.requireNonNull(station);
        this.date = Objects.requireNonNull(date);
        this.arrival = arrival;
        this.departure = departure;
    }

    public long getId() { return id; }
    public String getTrainId() { return trainId; }
    public String getStation() { return station; }
    public LocalDate getDate() { return date; }
    public LocalTime getArrival() { return arrival; }
    public LocalTime getDeparture() { return departure; }

    @Override
    public String toString() {
        return String.format("[%d] %s @ %s date=%s arr=%s dep=%s", id, trainId, station, date, arrival, departure);
    }
}


FILE: NotFoundException.java
public class NotFoundException extends Exception {
    public NotFoundException(String message) { super(message); }
}


FILE:Repository.java
package com.tracker.util;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;


public class Repository<K, V> {
    private final Map<K, V> map = new ConcurrentHashMap<>();

    public void save(K key, V value) {
        map.put(key, value);
    }

    public Optional<V> find(K key) {
        return Optional.ofNullable(map.get(key));
    }

    public List<V> findAll() {
        return new ArrayList<>(map.values());
    }

    public void delete(K key) {
        map.remove(key);
    }

    public List<V> filter(java.util.function.Predicate<V> predicate) {
        return map.values().stream().filter(predicate).collect(Collectors.toList());
    }
}


FILE:Database.java
package com.tracker.db;

import java.sql.*;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import com.tracker.model.*;

public class Database {
    private final String url;

    public Database(String url) throws SQLException {
        this.url = url;
        try (Connection c = getConnection()) {
            initialize(c);
        }
    }

    private Connection getConnection() throws SQLException {
        return DriverManager.getConnection(url);
    }

    private void initialize(Connection c) throws SQLException {
        try (Statement s = c.createStatement()) {
            s.execute("CREATE TABLE IF NOT EXISTS trains(id VARCHAR(50) PRIMARY KEY, name VARCHAR(255))");
            s.execute("CREATE TABLE IF NOT EXISTS schedules(id IDENTITY PRIMARY KEY, train_id VARCHAR(50), station VARCHAR(255), travel_date DATE, arrival TIME, departure TIME, FOREIGN KEY(train_id) REFERENCES trains(id))");
        }
    }

    public void upsertTrain(Train t) throws SQLException {
        String sql = "MERGE INTO trains (id, name) KEY(id) VALUES (?, ?)"; 
        try (Connection c = getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, t.getId());
            p.setString(2, t.getName());
            p.executeUpdate();
        }
    }

    public void addSchedule(ScheduleEntry e) throws SQLException {
        String sql = "INSERT INTO schedules(train_id, station, travel_date, arrival, departure) VALUES (?, ?, ?, ?, ?)";
        try (Connection c = getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, e.getTrainId());
            p.setString(2, e.getStation());
            p.setDate(3, Date.valueOf(e.getDate()));
            p.setTime(4, Time.valueOf(e.getArrival()));
            p.setTime(5, Time.valueOf(e.getDeparture()));
            p.executeUpdate();
        }
    }

    public List<ScheduleEntry> getSchedulesForTrain(String trainId) throws SQLException {
        String sql = "SELECT id, train_id, station, travel_date, arrival, departure FROM schedules WHERE train_id = ? ORDER BY travel_date, arrival";
        List<ScheduleEntry> out = new ArrayList<>();
        try (Connection c = getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, trainId);
            try (ResultSet rs = p.executeQuery()) {
                while (rs.next()) {
                    long id = rs.getLong(1);
                    String tId = rs.getString(2);
                    String station = rs.getString(3);
                    LocalDate date = rs.getDate(4).toLocalDate();
                    LocalTime arr = rs.getTime(5).toLocalTime();
                    LocalTime dep = rs.getTime(6).toLocalTime();
                    out.add(new ScheduleEntry(id, tId, station, date, arr, dep));
                }
            }
        }
        return out;
    }
}

FILE:TrainServer.java
package com.tracker.server;

import com.tracker.db.Database;
import com.tracker.model.Train;
import com.tracker.model.ScheduleEntry;
import com.tracker.exceptions.NotFoundException;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;


public class TrainServer {
    private final int port;
    private final Database db;
    private final ExecutorService pool = Executors.newCachedThreadPool();

    public TrainServer(int port, Database db) {
        this.port = port;
        this.db = db;
    }

    public void start() throws IOException {
        try (ServerSocket ss = new ServerSocket(port)) {
            System.out.println("TrainServer listening on port " + port);
            while (true) {
                Socket sock = ss.accept();
                pool.submit(() -> handleClient(sock));
            }
        }
    }

    private void handleClient(Socket s) {
        try (s; BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
             PrintWriter out = new PrintWriter(s.getOutputStream(), true)) {
            String line;
            while ((line = in.readLine()) != null) {
                String resp = process(line);
                out.println(resp);
                if ("BYE".equals(resp)) break;
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private String process(String cmd) {
        try {
            if (cmd.startsWith("ADD_TRAIN ")) {
                String payload = cmd.substring("ADD_TRAIN ".length());
                String[] parts = payload.split("\\|", 2);
                Train t = new Train(parts[0].trim(), parts[1].trim());
                db.upsertTrain(t);
                return "OK";
            }
            if (cmd.startsWith("ADD_SCHEDULE ")) {
                String payload = cmd.substring("ADD_SCHEDULE ".length());
                String[] p = payload.split("\\|");
                String trainId = p[0].trim();
                String station = p[1].trim();
                LocalDate date = LocalDate.parse(p[2]);
                LocalTime arr = LocalTime.parse(p[3]);
                LocalTime dep = LocalTime.parse(p[4]);
                db.addSchedule(new ScheduleEntry(0L, trainId, station, date, arr, dep));
                return "OK";
            }
            if (cmd.startsWith("GET_SCHEDULE ")) {
                String trainId = cmd.substring("GET_SCHEDULE ".length()).trim();
                List<ScheduleEntry> list = db.getSchedulesForTrain(trainId);
                if (list.isEmpty()) throw new NotFoundException("No schedule for " + trainId);
                StringBuilder sb = new StringBuilder();
                list.stream().map(Object::toString).forEach(line -> sb.append(line).append(""));
                sb.append("END");
                return sb.toString();
            }
            if (cmd.equals("QUIT")) return "BYE";
            return "ERROR Unknown command";
        } catch (SQLException sq) {
            return "ERROR DB: " + sq.getMessage();
        } catch (NotFoundException nfe) {
            return "ERROR: " + nfe.getMessage();
        } catch (Exception ex) {
            return "ERROR: " + ex.getMessage();
        }
    }

    public static void main(String[] args) throws Exception {
        
        String url = "jdbc:h2:./traintracker_db";
        Database db = new Database(url);
        TrainServer server = new TrainServer(9090, db);
        server.start();
    }
}


FILE:TrainClientGUI.java
package com.tracker.client;

import javax.swing.*;
import java.awt.*;
import java.awt.event.ActionEvent;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class TrainClientGUI extends JFrame {
    private final JTextField serverField = new JTextField("localhost:9090", 20);
    private final JTextArea log = new JTextArea(20, 50);

    public TrainClientGUI() {
        super("Train Schedule Client");
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setLayout(new BorderLayout());

        JPanel top = new JPanel();
        top.add(new JLabel("Server:"));
        top.add(serverField);
        add(top, BorderLayout.NORTH);

        JPanel center = new JPanel(new BorderLayout());
        log.setEditable(false);
        center.add(new JScrollPane(log), BorderLayout.CENTER);
        add(center, BorderLayout.CENTER);

        JPanel actions = new JPanel();
        JButton addTrainBtn = new JButton(new AbstractAction("Add Train") {
            @Override public void actionPerformed(ActionEvent e) { addTrain(); }
        });
        JButton addSchedBtn = new JButton(new AbstractAction("Add Schedule") {
            @Override public void actionPerformed(ActionEvent e) { addSchedule(); }
        });
        JButton getSchedBtn = new JButton(new AbstractAction("Get Schedule") {
            @Override public void actionPerformed(ActionEvent e) { getSchedule(); }
        });
        actions.add(addTrainBtn);
        actions.add(addSchedBtn);
        actions.add(getSchedBtn);
        add(actions, BorderLayout.SOUTH);

        pack(); setLocationRelativeTo(null);
    }

    private Socket connect() throws Exception {
        String[] parts = serverField.getText().split(":" );
        String host = parts[0]; int port = Integer.parseInt(parts[1]);
        return new Socket(host, port);
    }

    private void addTrain() {
        String id = JOptionPane.showInputDialog(this, "Train ID (e.g. T123):");
        if (id == null) return;
        String name = JOptionPane.showInputDialog(this, "Train Name:");
        if (name == null) return;
        sendCommand("ADD_TRAIN " + id + "|" + name);
    }

    private void addSchedule() {
        String trainId = JOptionPane.showInputDialog(this, "Train ID:"); if (trainId==null) return;
        String station = JOptionPane.showInputDialog(this, "Station:"); if (station==null) return;
        String date = JOptionPane.showInputDialog(this, "Date (YYYY-MM-DD):"); if (date==null) return;
        String arrival = JOptionPane.showInputDialog(this, "Arrival (HH:MM:SS):"); if (arrival==null) return;
        String departure = JOptionPane.showInputDialog(this, "Departure (HH:MM:SS):"); if (departure==null) return;
        sendCommand("ADD_SCHEDULE " + trainId + "|" + station + "|" + date + "|" + arrival + "|" + departure);
    }

    private void getSchedule() {
        String id = JOptionPane.showInputDialog(this, "Train ID:"); if (id==null) return;
        sendCommand("GET_SCHEDULE " + id);
    }

    private void sendCommand(String cmd) {
        new Thread(() -> {
            try (Socket s = connect();
                 PrintWriter out = new PrintWriter(s.getOutputStream(), true);
                 BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()))) {
                out.println(cmd);
                String line;
                StringBuilder sb = new StringBuilder();
                
                while ((line = in.readLine()) != null) {
                    sb.append(line).append("");
                    if (line.equals("END") || line.equals("OK") || line.startsWith("ERROR") || line.equals("BYE")) break;
                }
                SwingUtilities.invokeLater(() -> log.append("CMD: " + cmd + "" + sb.toString() + ""));
            } catch (Exception ex) {
                SwingUtilities.invokeLater(() -> log.append("Failed: " + ex.getMessage() + ""));
            }
        }).start();
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> new TrainClientGUI().setVisible(true));
    }
}


FILE: module-info.java:
/**
 * 
 */
/**
 * 
 */
module MiniProject {
	requires java.sql;
	requires java.desktop;
}

package com.netsync.gui;

import com.netsync.common.NetworkAddressPolicy;
import com.netsync.common.NetworkInterfaceDiscovery;
import com.netsync.common.NetworkMode;
import com.netsync.common.PresenceState;
import com.netsync.common.ProtocolLimits;
import javafx.animation.KeyFrame;
import javafx.animation.Timeline;
import javafx.application.Platform;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.control.Button;
import javafx.scene.control.CheckBox;
import javafx.scene.control.ComboBox;
import javafx.scene.control.Label;
import javafx.scene.control.ListCell;
import javafx.scene.control.ListView;
import javafx.scene.control.PasswordField;
import javafx.scene.control.RadioButton;
import javafx.scene.control.ScrollPane;
import javafx.scene.control.TextField;
import javafx.scene.control.ToggleGroup;
import javafx.scene.control.Tooltip;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.FlowPane;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.VBox;
import javafx.scene.shape.Circle;
import javafx.util.Duration;
import javafx.util.StringConverter;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/** JavaFX Server Administration Dashboard bound to {@link ServerDashboardController}. */
public final class ServerDashboardView extends BorderPane {
    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss")
            .withZone(ZoneId.systemDefault());

    private static final class AccountRowControls {
        final HBox container;
        final TextField usernameField;
        final PasswordField passwordField;
        final Button removeButton;

        AccountRowControls(String initialUsername, Runnable onRemove) {
            usernameField = new TextField(initialUsername);
            usernameField.setPromptText("Username (e.g. alice)");
            usernameField.setPrefWidth(120);
            usernameField.setMinWidth(95);
            HBox.setHgrow(usernameField, Priority.SOMETIMES);

            passwordField = new PasswordField();
            passwordField.setPromptText("Disposable password");
            passwordField.setPrefWidth(145);
            passwordField.setMinWidth(110);
            HBox.setHgrow(passwordField, Priority.ALWAYS);

            removeButton = new Button("Remove");
            removeButton.getStyleClass().add("btn-danger");
            removeButton.setMinWidth(Region.USE_PREF_SIZE);
            removeButton.setPrefWidth(82);
            HBox.setHgrow(removeButton, Priority.NEVER);
            removeButton.setOnAction(e -> onRemove.run());

            container = new HBox(8, usernameField, passwordField, removeButton);
            container.setAlignment(Pos.CENTER_LEFT);
        }
    }

    private final ServerDashboardController controller;
    private final Timeline monitorTimer;

    private final Label statusBadge = new Label("STOPPED");
    private final Label statusDetailLabel = new Label("Configure disposable demo accounts and start the server.");
    private final Label statusModeLabel = new Label("Loopback 127.0.0.1 • Unencrypted Local Demo");
    private final Label warningText = new Label(NetworkAddressPolicy.LOCAL_WARNING);
    private final ToggleGroup modeGroup = new ToggleGroup();
    private final RadioButton localModeRadio = new RadioButton("Local Mode (Loopback)");
    private final RadioButton lanModeRadio = new RadioButton("LAN Mode (Private IPv4)");
    private final ComboBox<NetworkInterfaceDiscovery.DiscoveredInterface> interfaceCombo = new ComboBox<>();
    private final Button refreshInterfacesButton = new Button("Refresh");
    private final TextField bindField = new TextField(ProtocolLimits.BIND_ADDRESS);
    private VBox bindBox;
    private VBox interfaceBox;
    private final TextField tcpPortField = new TextField(String.valueOf(ProtocolLimits.TCP_PORT));
    private final TextField udpPortField = new TextField(String.valueOf(ProtocolLimits.UDP_PORT));
    private final CheckBox insecureDemoCheck = new CheckBox("Acknowledge local/demo unencrypted operation (--insecure-demo)");
    private final CheckBox lanAckCheck = new CheckBox("Acknowledge unencrypted LAN operation on trusted private network (--lan)");
    private final VBox accountsContainer = new VBox(8);
    private final List<AccountRowControls> accountRows = new ArrayList<>();
    private final Button addAccountButton = new Button("+ Add Account");
    private final Button startButton = new Button("Start Server");
    private final Button stopButton = new Button("Stop Server");
    private final Button restartButton = new Button("Restart");
    private final Button copyInfoButton = new Button("Copy Connection Info");
    private final Label errorBannerLabel = new Label();
    private final HBox errorBanner = new HBox(errorBannerLabel);

    private final Label modeMetricValue = new Label("LOCAL");
    private final Label tcpMetricValue = new Label("127.0.0.1:5050");
    private final Label udpMetricValue = new Label("127.0.0.1:5051");
    private final Label accountsMetricValue = new Label("0");
    private final Label sessionsMetricValue = new Label("0");
    private final Label transfersMetricValue = new Label("0");
    private final Label uptimeMetricValue = new Label("00:00:00");

    private final ListView<ServerModels.MonitoredSession> sessionsList = new ListView<>();
    private final ListView<ServerModels.ActivityLogEntry> logList = new ListView<>();
    private ServerModels.ServerSnapshot lastSnapshot;

    public ServerDashboardView(ServerDashboardController controller) {
        this.controller = controller;
        getStyleClass().add("app-root");

        setTop(buildTopBar());
        setCenter(buildMainContent());
        setBottom(buildStatusBar());

        addAccountRow("alice");
        addAccountRow("bob");
        addAccountRow("carol");

        configureActions();
        controller.setListener(new ServerDashboardController.Listener() {
            @Override
            public void onSnapshot(ServerModels.ServerSnapshot snapshot) {
                renderSnapshot(snapshot);
            }

            @Override
            public void onLogEntry(ServerModels.ActivityLogEntry entry) {
                logList.getItems().add(entry);
                if (logList.getItems().size() > ServerDashboardController.MAX_LOG_ENTRIES) {
                    logList.getItems().removeFirst();
                }
                logList.scrollTo(logList.getItems().size() - 1);
            }
        });

        monitorTimer = new Timeline(new KeyFrame(Duration.seconds(1), e -> controller.refreshMonitoring()));
        monitorTimer.setCycleCount(Timeline.INDEFINITE);
        monitorTimer.play();
    }

    private HBox buildTopBar() {
        Label brand = new Label("NetSync Server");
        brand.getStyleClass().add("brand-title");
        Label subtitle = new Label("Local Administration Dashboard");
        subtitle.getStyleClass().add("text-secondary");
        VBox titleBox = new VBox(2, brand, subtitle);

        statusBadge.getStyleClass().addAll("badge", "badge-neutral");

        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);

        startButton.getStyleClass().add("btn-success");
        startButton.setMinWidth(Region.USE_PREF_SIZE);
        stopButton.getStyleClass().add("btn-danger");
        stopButton.setMinWidth(Region.USE_PREF_SIZE);
        stopButton.setDisable(true);
        restartButton.setMinWidth(Region.USE_PREF_SIZE);
        restartButton.setDisable(true);
        copyInfoButton.setMinWidth(Region.USE_PREF_SIZE);
        copyInfoButton.setDisable(true);
        copyInfoButton.setTooltip(new Tooltip("Copy actual host, TCP/UDP ports, and mode for team clients"));

        HBox controls = new HBox(8, copyInfoButton, startButton, stopButton, restartButton);
        controls.setAlignment(Pos.CENTER_RIGHT);

        HBox bar = new HBox(14, titleBox, statusBadge, spacer, controls);
        bar.setAlignment(Pos.CENTER_LEFT);
        bar.getStyleClass().add("topbar");
        return bar;
    }

    private HBox buildMainContent() {
        VBox leftConfig = buildConfigurationPanel();
        ScrollPane leftScroll = new ScrollPane(leftConfig);
        leftScroll.setFitToWidth(true);
        leftScroll.setHbarPolicy(ScrollPane.ScrollBarPolicy.NEVER);
        leftScroll.setPrefWidth(455);
        leftScroll.setMinWidth(405);

        VBox rightMonitor = buildMonitoringPanel();
        HBox.setHgrow(rightMonitor, Priority.ALWAYS);

        HBox body = new HBox(16, leftScroll, rightMonitor);
        body.setPadding(new Insets(16));
        return body;
    }

    private VBox buildConfigurationPanel() {
        warningText.setWrapText(true);
        warningText.setMaxWidth(Double.MAX_VALUE);
        warningText.setMinHeight(Region.USE_PREF_SIZE);
        VBox warningBanner = new VBox(warningText);
        warningBanner.getStyleClass().add("warning-banner");
        warningBanner.setMinHeight(Region.USE_PREF_SIZE);

        errorBannerLabel.setWrapText(true);
        errorBannerLabel.setMaxWidth(Double.MAX_VALUE);
        errorBannerLabel.setMinHeight(Region.USE_PREF_SIZE);
        HBox.setHgrow(errorBannerLabel, Priority.ALWAYS);
        errorBanner.getStyleClass().add("error-banner");
        errorBanner.setMinHeight(Region.USE_PREF_SIZE);
        errorBanner.setVisible(false);
        errorBanner.setManaged(false);

        Label netHeader = new Label("Network Configuration");
        netHeader.getStyleClass().add("section-title");

        localModeRadio.setToggleGroup(modeGroup);
        lanModeRadio.setToggleGroup(modeGroup);
        localModeRadio.setSelected(true);
        HBox modeRow = new HBox(16, localModeRadio, lanModeRadio);
        modeRow.setAlignment(Pos.CENTER_LEFT);

        bindField.setEditable(false);
        bindField.setTooltip(new Tooltip("Fixed loopback-only demonstration address"));

        interfaceCombo.setPromptText("Select a local IPv4 interface...");
        interfaceCombo.setMaxWidth(Double.MAX_VALUE);
        interfaceCombo.setConverter(new StringConverter<>() {
            @Override
            public String toString(NetworkInterfaceDiscovery.DiscoveredInterface item) {
                return item == null ? "" : item.displayLabel();
            }

            @Override
            public NetworkInterfaceDiscovery.DiscoveredInterface fromString(String s) {
                return null;
            }
        });
        interfaceCombo.setCellFactory(lv -> new ListCell<>() {
            @Override
            protected void updateItem(NetworkInterfaceDiscovery.DiscoveredInterface item, boolean empty) {
                super.updateItem(item, empty);
                setText(empty || item == null ? null : item.displayLabel());
            }
        });
        refreshInterfacesButton.setMinWidth(Region.USE_PREF_SIZE);
        HBox.setHgrow(interfaceCombo, Priority.ALWAYS);
        HBox ifaceRow = new HBox(8, interfaceCombo, refreshInterfacesButton);
        ifaceRow.setAlignment(Pos.CENTER_LEFT);

        tcpPortField.setPromptText("5050");
        udpPortField.setPromptText("5051");

        bindBox = labeledField("Bind Address (Fixed Loopback)", bindField);
        Label ifaceLbl = new Label("LAN Network Interface (Explicit Selection Required)");
        ifaceLbl.getStyleClass().add("subsection-title");
        interfaceBox = new VBox(4, ifaceLbl, ifaceRow);
        interfaceBox.setVisible(false);
        interfaceBox.setManaged(false);

        VBox tcpBox = labeledField("TCP Port", tcpPortField);
        VBox udpBox = labeledField("UDP Presence Port", udpPortField);
        HBox portRow = new HBox(10, tcpBox, udpBox);
        HBox.setHgrow(tcpBox, Priority.ALWAYS);
        HBox.setHgrow(udpBox, Priority.ALWAYS);

        insecureDemoCheck.setWrapText(true);
        insecureDemoCheck.setMinHeight(Region.USE_PREF_SIZE);
        lanAckCheck.setWrapText(true);
        lanAckCheck.setMinHeight(Region.USE_PREF_SIZE);
        lanAckCheck.setVisible(false);
        lanAckCheck.setManaged(false);

        VBox netCard = new VBox(10, netHeader, modeRow, bindBox, interfaceBox, portRow, insecureDemoCheck, lanAckCheck);
        netCard.getStyleClass().add("card");
        netCard.setMinHeight(Region.USE_PREF_SIZE);

        Label accHeader = new Label("Disposable Demo Accounts");
        accHeader.getStyleClass().add("section-title");
        Label accHint = new Label("Enter disposable passwords in memory (never stored on disk).");
        accHint.getStyleClass().add("text-secondary");
        accHint.setWrapText(true);

        addAccountButton.getStyleClass().add("btn-primary");
        addAccountButton.setOnAction(e -> addAccountRow(""));

        accountsContainer.setPadding(new Insets(0, 8, 0, 0));
        ScrollPane accScroll = new ScrollPane(accountsContainer);
        accScroll.setFitToWidth(true);
        accScroll.setPrefViewportHeight(180);
        accScroll.setMinHeight(120);
        VBox.setVgrow(accScroll, Priority.ALWAYS);

        VBox accCard = new VBox(10, accHeader, accHint, accScroll, addAccountButton);
        accCard.getStyleClass().add("card");
        VBox.setVgrow(accCard, Priority.ALWAYS);

        return new VBox(12, warningBanner, errorBanner, netCard, accCard);
    }

    private VBox buildMonitoringPanel() {
        FlowPane metricsGrid = new FlowPane(10, 10,
                metricCard("Network Mode", modeMetricValue),
                metricCard("TCP Endpoint", tcpMetricValue),
                metricCard("UDP Presence", udpMetricValue),
                metricCard("Uptime", uptimeMetricValue),
                metricCard("Configured Accounts", accountsMetricValue),
                metricCard("Active Sessions", sessionsMetricValue),
                metricCard("Active Transfers", transfersMetricValue));
        metricsGrid.setPrefWrapLength(560);
        metricsGrid.setMinHeight(Region.USE_PREF_SIZE);

        Label sessionsTitle = new Label("Authenticated Sessions & Presence");
        sessionsTitle.getStyleClass().add("section-title");

        sessionsList.setPlaceholder(new Label("No authenticated clients connected."));
        sessionsList.setCellFactory(lv -> new ListCell<>() {
            @Override
            protected void updateItem(ServerModels.MonitoredSession item, boolean empty) {
                super.updateItem(item, empty);
                if (empty || item == null) {
                    setGraphic(null);
                    setText(null);
                    return;
                }
                Circle dot = new Circle(5);
                dot.getStyleClass().add(item.presenceState() == PresenceState.ONLINE
                        ? "status-dot-online" : "status-dot-offline");
                Label user = new Label(item.username());
                user.getStyleClass().add("text-primary");
                user.setStyle("-fx-font-weight: bold;");
                Label id = new Label("Client ID: " + item.clientId());
                id.getStyleClass().addAll("text-secondary", "text-mono");
                Region spacer = new Region();
                HBox.setHgrow(spacer, Priority.ALWAYS);
                Label stateBadge = new Label(item.presenceState().name());
                stateBadge.getStyleClass().addAll("badge",
                        item.presenceState() == PresenceState.ONLINE ? "badge-success" : "badge-neutral");
                HBox row = new HBox(10, dot, new VBox(2, user, id), spacer, stateBadge);
                row.setAlignment(Pos.CENTER_LEFT);
                row.getStyleClass().add("card-subtle");
                setGraphic(row);
            }
        });
        sessionsList.setPrefHeight(190);
        VBox sessionsCard = new VBox(8, sessionsTitle, sessionsList);
        sessionsCard.getStyleClass().add("card");
        VBox.setVgrow(sessionsList, Priority.ALWAYS);
        VBox.setVgrow(sessionsCard, Priority.ALWAYS);

        Label logTitle = new Label("Server Activity Log (Bounded, Non-Sensitive)");
        logTitle.getStyleClass().add("section-title");
        logList.setPlaceholder(new Label("No server activity yet."));
        logList.setCellFactory(lv -> new ListCell<>() {
            @Override
            protected void updateItem(ServerModels.ActivityLogEntry item, boolean empty) {
                super.updateItem(item, empty);
                if (empty || item == null) {
                    setText(null);
                    setGraphic(null);
                    return;
                }
                Label line = new Label("[" + TIME_FMT.format(item.timestamp()) + "] [" + item.level() + "] " + item.message());
                line.getStyleClass().add("text-mono");
                line.setWrapText(true);
                if ("ERROR".equals(item.level())) {
                    line.setStyle("-fx-text-fill: #FCA5A5;");
                } else {
                    line.setStyle("-fx-text-fill: #CBD5E1;");
                }
                setGraphic(line);
            }
        });
        logList.setPrefHeight(165);
        VBox logCard = new VBox(8, logTitle, logList);
        logCard.getStyleClass().add("card");
        VBox.setVgrow(logList, Priority.ALWAYS);

        return new VBox(12, metricsGrid, sessionsCard, logCard);
    }

    private HBox buildStatusBar() {
        statusDetailLabel.getStyleClass().add("text-secondary");
        statusModeLabel.getStyleClass().add("text-secondary");
        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);
        HBox bar = new HBox(12, statusDetailLabel, spacer, statusModeLabel);
        bar.getStyleClass().add("statusbar");
        return bar;
    }

    private VBox metricCard(String label, Label valueLabel) {
        Label lbl = new Label(label);
        lbl.getStyleClass().add("metric-label");
        lbl.setMinWidth(Region.USE_PREF_SIZE);
        valueLabel.getStyleClass().add("metric-value");
        valueLabel.setMinWidth(Region.USE_PREF_SIZE);
        VBox card = new VBox(4, lbl, valueLabel);
        card.getStyleClass().add("card");
        card.setMinWidth(178);
        card.setPrefWidth(190);
        return card;
    }

    private VBox labeledField(String label, TextField field) {
        Label lbl = new Label(label);
        lbl.getStyleClass().add("subsection-title");
        return new VBox(4, lbl, field);
    }

    private void addAccountRow(String defaultUsername) {
        final AccountRowControls[] holder = new AccountRowControls[1];
        holder[0] = new AccountRowControls(defaultUsername, () -> {
            accountRows.remove(holder[0]);
            accountsContainer.getChildren().remove(holder[0].container);
        });
        accountRows.add(holder[0]);
        accountsContainer.getChildren().add(holder[0].container);
    }

    private void configureActions() {
        startButton.setOnAction(e -> triggerStart(false));
        stopButton.setOnAction(e -> {
            hideError();
            controller.stopServer();
        });
        restartButton.setOnAction(e -> triggerStart(true));
        copyInfoButton.setOnAction(e -> copyConnectionInfo());
        refreshInterfacesButton.setOnAction(e -> refreshInterfaces());
        modeGroup.selectedToggleProperty().addListener((obs, oldVal, newVal) -> onNetworkModeChanged());
        interfaceCombo.valueProperty().addListener((obs, oldVal, newVal) -> {
            if (lanModeRadio.isSelected() && oldVal != newVal) {
                lanAckCheck.setSelected(false);
                updateStartButtonState();
            }
        });
        insecureDemoCheck.selectedProperty().addListener((obs, oldVal, newVal) -> updateStartButtonState());
        lanAckCheck.selectedProperty().addListener((obs, oldVal, newVal) -> updateStartButtonState());
    }

    private void onNetworkModeChanged() {
        hideError();
        boolean lan = lanModeRadio.isSelected();
        lanAckCheck.setSelected(false);
        bindBox.setVisible(!lan);
        bindBox.setManaged(!lan);
        interfaceBox.setVisible(lan);
        interfaceBox.setManaged(lan);
        lanAckCheck.setVisible(lan);
        lanAckCheck.setManaged(lan);
        warningText.setText(NetworkAddressPolicy.warningFor(lan ? NetworkMode.LAN : NetworkMode.LOCAL));
        statusModeLabel.setText(lan
                ? "LAN Mode • Unencrypted Trusted-Network Demo"
                : "Loopback 127.0.0.1 • Unencrypted Local Demo");
        if (lan) {
            refreshInterfaces();
        }
        updateStartButtonState();
    }

    private void refreshInterfaces() {
        refreshInterfacesButton.setDisable(true);
        String previouslySelected = interfaceCombo.getValue() != null ? interfaceCombo.getValue().ipv4Address() : null;
        controller.discoverInterfacesAsync().whenComplete((list, err) -> Platform.runLater(() -> {
            boolean busyOrRunning = lastSnapshot != null && (lastSnapshot.state() == ServerModels.ServerState.RUNNING
                    || lastSnapshot.state() == ServerModels.ServerState.STARTING
                    || lastSnapshot.state() == ServerModels.ServerState.STOPPING);
            refreshInterfacesButton.setDisable(busyOrRunning || !lanModeRadio.isSelected());
            if (err != null) {
                interfaceCombo.getItems().clear();
                interfaceCombo.setValue(null);
                showError("Unable to inspect local network interfaces.");
                updateStartButtonState();
                return;
            }
            interfaceCombo.getItems().setAll(list);
            if (list.isEmpty()) {
                interfaceCombo.setValue(null);
                showError("No active RFC 1918 private IPv4 interfaces were found. Connect to a Wi-Fi or Ethernet network and click Refresh.");
            } else {
                // Never auto-select the first discovered address; only restore an explicit prior choice if still active.
                NetworkInterfaceDiscovery.DiscoveredInterface preserved = null;
                if (previouslySelected != null) {
                    for (var item : list) {
                        if (previouslySelected.equals(item.ipv4Address())) {
                            preserved = item;
                            break;
                        }
                    }
                }
                interfaceCombo.setValue(preserved);
                if (previouslySelected != null && preserved == null) {
                    lanAckCheck.setSelected(false);
                }
            }
            updateStartButtonState();
        }));
    }

    private void copyConnectionInfo() {
        ServerModels.ServerSnapshot snap = lastSnapshot;
        if (snap == null || snap.state() != ServerModels.ServerState.RUNNING) {
            return;
        }
        ClipboardContent content = new ClipboardContent();
        content.putString(ServerModels.formatConnectionInfo(snap));
        Clipboard.getSystemClipboard().setContent(content);
        statusDetailLabel.setText("Copied " + snap.networkMode() + " connection info to clipboard.");
    }

    private void triggerStart(boolean restart) {
        hideError();
        int tcpPort;
        int udpPort;
        try {
            tcpPort = Integer.parseInt(tcpPortField.getText().trim());
            udpPort = Integer.parseInt(udpPortField.getText().trim());
        } catch (NumberFormatException ex) {
            showError("TCP and UDP ports must be integers between 0 and 65535.");
            return;
        }
        NetworkMode mode = lanModeRadio.isSelected() ? NetworkMode.LAN : NetworkMode.LOCAL;
        String bindAddr;
        if (mode == NetworkMode.LAN) {
            NetworkInterfaceDiscovery.DiscoveredInterface chosen = interfaceCombo.getValue();
            if (chosen == null) {
                showError("Select an active private IPv4 network interface before starting LAN Mode.");
                return;
            }
            bindAddr = chosen.ipv4Address();
        } else {
            bindAddr = ProtocolLimits.BIND_ADDRESS;
        }

        List<ServerDashboardController.AccountInput> inputs = new ArrayList<>();
        for (AccountRowControls row : accountRows) {
            String user = row.usernameField.getText() == null ? "" : row.usernameField.getText().trim();
            char[] pass = row.passwordField.getText() == null ? new char[0] : row.passwordField.getText().toCharArray();
            if (!user.isEmpty() || pass.length > 0) {
                inputs.add(new ServerDashboardController.AccountInput(user, pass));
            }
        }
        boolean ack = insecureDemoCheck.isSelected();
        boolean lanAck = lanAckCheck.isSelected();
        var future = restart
                ? controller.restartServer(mode, bindAddr, ack, lanAck, tcpPort, udpPort, inputs)
                : controller.startServer(mode, bindAddr, ack, lanAck, tcpPort, udpPort, inputs);
        // Note: JavaFX PasswordField stores immutable Strings internally; clearing UI fields avoids keeping text on screen.
        future.whenComplete((snap, err) -> {
            if (err != null) {
                Throwable cause = err.getCause() != null ? err.getCause() : err;
                Platform.runLater(() -> showError(cause.getMessage()));
            }
        });
    }

    private void renderSnapshot(ServerModels.ServerSnapshot snap) {
        this.lastSnapshot = snap;
        statusBadge.setText(snap.state().name());
        statusBadge.getStyleClass().removeAll("badge-success", "badge-warning", "badge-error", "badge-neutral");
        switch (snap.state()) {
            case RUNNING -> statusBadge.getStyleClass().add("badge-success");
            case STARTING, STOPPING -> statusBadge.getStyleClass().add("badge-warning");
            case FAILED -> statusBadge.getStyleClass().add("badge-error");
            case STOPPED -> statusBadge.getStyleClass().add("badge-neutral");
        }

        statusDetailLabel.setText(snap.statusMessage());
        modeMetricValue.setText(snap.networkMode().name());
        tcpMetricValue.setText(snap.bindAddress() + ":" + snap.tcpPort());
        udpMetricValue.setText(snap.bindAddress() + ":" + snap.udpPort());
        accountsMetricValue.setText(String.valueOf(snap.configuredAccountCount()));
        sessionsMetricValue.setText(String.valueOf(snap.sessions().size()));
        transfersMetricValue.setText(String.valueOf(snap.activeTransferCount()));
        uptimeMetricValue.setText(formatUptime(snap.uptimeSeconds()));

        boolean busy = snap.state() == ServerModels.ServerState.STARTING || snap.state() == ServerModels.ServerState.STOPPING;
        boolean running = snap.state() == ServerModels.ServerState.RUNNING;
        updateStartButtonState();
        stopButton.setDisable(busy || !running);
        restartButton.setDisable(busy || !running);
        copyInfoButton.setDisable(!running);
        localModeRadio.setDisable(busy || running);
        lanModeRadio.setDisable(busy || running);
        interfaceCombo.setDisable(busy || running);
        refreshInterfacesButton.setDisable(busy || running || !lanModeRadio.isSelected());
        tcpPortField.setDisable(busy || running);
        udpPortField.setDisable(busy || running);
        insecureDemoCheck.setDisable(busy || running);
        lanAckCheck.setDisable(busy || running);
        addAccountButton.setDisable(busy || running);
        for (AccountRowControls row : accountRows) {
            row.usernameField.setDisable(busy || running);
            row.passwordField.setDisable(busy || running);
            row.removeButton.setDisable(busy || running);
        }

        sessionsList.getItems().setAll(snap.sessions());
    }

    private void updateStartButtonState() {
        ServerModels.ServerState current = lastSnapshot == null ? ServerModels.ServerState.STOPPED : lastSnapshot.state();
        boolean busyOrRunning = current == ServerModels.ServerState.STARTING
                || current == ServerModels.ServerState.STOPPING
                || current == ServerModels.ServerState.RUNNING;
        if (busyOrRunning) {
            startButton.setDisable(true);
            return;
        }
        if (lanModeRadio.isSelected()) {
            boolean ready = interfaceCombo.getValue() != null
                    && insecureDemoCheck.isSelected()
                    && lanAckCheck.isSelected();
            startButton.setDisable(!ready);
        } else {
            startButton.setDisable(false);
        }
    }

    private void showError(String message) {
        errorBannerLabel.setText(message != null ? message : "Operation failed.");
        errorBanner.setVisible(true);
        errorBanner.setManaged(true);
    }

    private void hideError() {
        errorBanner.setVisible(false);
        errorBanner.setManaged(false);
    }

    private static String formatUptime(long totalSeconds) {
        long h = totalSeconds / 3600;
        long m = (totalSeconds % 3600) / 60;
        long s = totalSeconds % 60;
        return String.format("%02d:%02d:%02d", h, m, s);
    }

    public void dispose() {
        monitorTimer.stop();
        for (AccountRowControls row : accountRows) {
            row.passwordField.clear();
        }
    }
}

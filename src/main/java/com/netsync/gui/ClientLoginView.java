package com.netsync.gui;

import com.netsync.common.NetworkAddressPolicy;
import com.netsync.common.NetworkMode;
import com.netsync.common.ProtocolLimits;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.control.Button;
import javafx.scene.control.CheckBox;
import javafx.scene.control.Label;
import javafx.scene.control.PasswordField;
import javafx.scene.control.ProgressIndicator;
import javafx.scene.control.RadioButton;
import javafx.scene.control.TextField;
import javafx.scene.control.ToggleGroup;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.Region;
import javafx.scene.layout.StackPane;
import javafx.scene.layout.VBox;

import java.util.Arrays;

/** JavaFX Login and Connection Screen for the NetSync desktop client. */
public final class ClientLoginView extends StackPane {
    private final ClientSessionController controller;

    private final ToggleGroup modeGroup = new ToggleGroup();
    private final RadioButton localModeRadio = new RadioButton("Local Mode (Loopback)");
    private final RadioButton lanModeRadio = new RadioButton("LAN Mode (Private IPv4)");
    private final Label warningText = new Label("Local educational demo: loopback (127.0.0.1) only, no TLS encryption. Use disposable credentials only.");
    private final Label hostTitleLabel = new Label("Server Address (Loopback)");
    private final TextField hostField = new TextField(ProtocolLimits.BIND_ADDRESS);
    private final TextField tcpPortField = new TextField(String.valueOf(ProtocolLimits.TCP_PORT));
    private final TextField udpPortField = new TextField(String.valueOf(ProtocolLimits.UDP_PORT));
    private final TextField usernameField = new TextField();
    private final PasswordField passwordField = new PasswordField();
    private final CheckBox lanAckCheck = new CheckBox("Acknowledge unencrypted LAN operation on trusted private network");
    private final Button signInButton = new Button("Connect & Sign In");
    private final ProgressIndicator spinner = new ProgressIndicator();
    private final Label statusLabel = new Label("Ready to connect to local NetSync server.");
    private final Label errorLabel = new Label();
    private final HBox errorBanner = new HBox(errorLabel);

    public ClientLoginView(ClientSessionController controller) {
        this.controller = controller;
        getStyleClass().add("app-root");
        setPadding(new Insets(24));

        VBox card = new VBox(12);
        card.getStyleClass().add("card");
        card.setMaxWidth(480);
        card.setPadding(new Insets(24));

        Label brand = new Label("NetSync");
        brand.getStyleClass().add("brand-title");
        Label subtitle = new Label("Private Messaging & Verified File Transfer");
        subtitle.getStyleClass().add("text-secondary");
        VBox header = new VBox(3, brand, subtitle);

        localModeRadio.setToggleGroup(modeGroup);
        lanModeRadio.setToggleGroup(modeGroup);
        localModeRadio.setSelected(true);
        HBox modeRow = new HBox(16, localModeRadio, lanModeRadio);
        modeRow.setAlignment(Pos.CENTER_LEFT);

        warningText.setWrapText(true);
        warningText.setMinHeight(Region.USE_PREF_SIZE);
        HBox warningBanner = new HBox(warningText);
        warningBanner.getStyleClass().add("warning-banner");
        warningBanner.setMinHeight(Region.USE_PREF_SIZE);

        errorLabel.setWrapText(true);
        errorLabel.setMinHeight(Region.USE_PREF_SIZE);
        errorBanner.getStyleClass().add("error-banner");
        errorBanner.setMinHeight(Region.USE_PREF_SIZE);
        errorBanner.setVisible(false);
        errorBanner.setManaged(false);

        hostField.setPromptText("127.0.0.1");
        tcpPortField.setPromptText("5050");
        udpPortField.setPromptText("5051");
        usernameField.setPromptText("Username (e.g. alice)");
        passwordField.setPromptText("Disposable password");

        hostTitleLabel.getStyleClass().add("subsection-title");
        VBox hostBox = new VBox(4, hostTitleLabel, hostField);
        VBox tcpBox = labeled("TCP Port", tcpPortField);
        VBox udpBox = labeled("UDP Port", udpPortField);
        HBox portsRow = new HBox(10, tcpBox, udpBox);
        HBox.setHgrow(tcpBox, Priority.ALWAYS);
        HBox.setHgrow(udpBox, Priority.ALWAYS);

        VBox userBox = labeled("Username", usernameField);
        VBox passBox = labeled("Password", passwordField);

        lanAckCheck.setWrapText(true);
        lanAckCheck.setMinHeight(Region.USE_PREF_SIZE);
        lanAckCheck.setVisible(false);
        lanAckCheck.setManaged(false);

        signInButton.getStyleClass().add("btn-primary");
        signInButton.setMaxWidth(Double.MAX_VALUE);
        signInButton.setDefaultButton(true);
        signInButton.setOnAction(e -> submitLogin());
        passwordField.setOnAction(e -> submitLogin());

        modeGroup.selectedToggleProperty().addListener((obs, oldVal, newVal) -> onModeChanged());
        hostField.textProperty().addListener((obs, oldVal, newVal) -> {
            if (lanModeRadio.isSelected() && !java.util.Objects.equals(oldVal, newVal)) {
                lanAckCheck.setSelected(false);
                updateSignInAvailability(false);
            }
        });
        lanAckCheck.selectedProperty().addListener((obs, oldVal, newVal) -> updateSignInAvailability(false));

        spinner.setPrefSize(18, 18);
        spinner.setVisible(false);
        spinner.setManaged(false);
        statusLabel.getStyleClass().add("text-secondary");
        statusLabel.setWrapText(true);
        HBox statusRow = new HBox(8, spinner, statusLabel);
        statusRow.setAlignment(Pos.CENTER_LEFT);

        card.getChildren().addAll(
                header, modeRow, warningBanner, errorBanner,
                hostBox, portsRow, userBox, passBox, lanAckCheck, signInButton, statusRow);
        getChildren().add(card);
        StackPane.setAlignment(card, Pos.CENTER);
    }

    private void onModeChanged() {
        hideError();
        boolean lan = lanModeRadio.isSelected();
        lanAckCheck.setSelected(false);
        lanAckCheck.setVisible(lan);
        lanAckCheck.setManaged(lan);
        if (lan) {
            hostTitleLabel.setText("Server IPv4 Address (LAN)");
            if (ProtocolLimits.BIND_ADDRESS.equals(hostField.getText().trim())) {
                hostField.clear();
            }
            hostField.setPromptText("e.g. 192.168.1.100");
            warningText.setText(NetworkAddressPolicy.LAN_WARNING);
            statusLabel.setText("Enter the central server's LAN IPv4 address and acknowledge unencrypted LAN operation.");
        } else {
            hostTitleLabel.setText("Server Address (Loopback)");
            hostField.setText(ProtocolLimits.BIND_ADDRESS);
            hostField.setPromptText("127.0.0.1");
            warningText.setText("Local educational demo: loopback (127.0.0.1) only, no TLS encryption. Use disposable credentials only.");
            statusLabel.setText("Ready to connect to local NetSync server.");
        }
        updateSignInAvailability(false);
    }

    private VBox labeled(String title, TextField field) {
        Label label = new Label(title);
        label.getStyleClass().add("subsection-title");
        return new VBox(4, label, field);
    }

    private void submitLogin() {
        hideError();
        NetworkMode mode = lanModeRadio.isSelected() ? NetworkMode.LAN : NetworkMode.LOCAL;
        boolean lanAck = lanAckCheck.isSelected();
        if (mode == NetworkMode.LAN && !lanAck) {
            showError("Acknowledge unencrypted LAN operation before connecting to a LAN server.");
            return;
        }
        String host = hostField.getText() == null ? "" : hostField.getText().trim();
        int tcpPort;
        int udpPort;
        try {
            tcpPort = Integer.parseInt(tcpPortField.getText().trim());
            udpPort = Integer.parseInt(udpPortField.getText().trim());
        } catch (NumberFormatException ex) {
            showError("TCP and UDP ports must be valid integers between 1 and 65535.");
            return;
        }
        String username = usernameField.getText() == null ? "" : usernameField.getText().trim();
        String rawPass = passwordField.getText();
        char[] passwordChars = rawPass == null ? new char[0] : rawPass.toCharArray();
        passwordField.clear();

        setBusy(true, "Connecting (" + mode + ") and signing in...");
        var future = controller.connectAndLogin(mode, lanAck, host, tcpPort, udpPort, username, passwordChars);
        Arrays.fill(passwordChars, '\0');
        future.whenComplete((session, err) -> {
            if (err != null) {
                Throwable cause = err.getCause() != null ? err.getCause() : err;
                javafx.application.Platform.runLater(() -> {
                    setBusy(false, "Sign-in did not complete.");
                    showError(cause.getMessage());
                });
            }
        });
    }

    public void setStatus(boolean connecting, String statusMessage, String errorMessage) {
        setBusy(connecting, statusMessage);
        if (errorMessage != null && !errorMessage.isBlank()) {
            showError(errorMessage);
        }
    }

    private void setBusy(boolean busy, String status) {
        localModeRadio.setDisable(busy);
        lanModeRadio.setDisable(busy);
        hostField.setDisable(busy);
        tcpPortField.setDisable(busy);
        udpPortField.setDisable(busy);
        usernameField.setDisable(busy);
        passwordField.setDisable(busy);
        lanAckCheck.setDisable(busy);
        updateSignInAvailability(busy);
        spinner.setVisible(busy);
        spinner.setManaged(busy);
        if (status != null && !status.isBlank()) {
            statusLabel.setText(status);
        }
    }

    private void updateSignInAvailability(boolean busy) {
        if (busy) {
            signInButton.setDisable(true);
            return;
        }
        if (lanModeRadio.isSelected()) {
            signInButton.setDisable(!lanAckCheck.isSelected());
        } else {
            signInButton.setDisable(false);
        }
    }

    private void showError(String msg) {
        errorLabel.setText(msg != null ? msg : "Sign-in failed.");
        errorBanner.setVisible(true);
        errorBanner.setManaged(true);
    }

    private void hideError() {
        errorBanner.setVisible(false);
        errorBanner.setManaged(false);
    }
}

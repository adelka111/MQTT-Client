package utb.fai;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu. 
 * 
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    // planovac s jednim vlaknem, bezi v nem vsechny prikazy i casovace (vzdy jen
    // jedna uloha najednou, proto nepotrebujeme synchronized)
    private ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    // naplanovane automaticke zastaveni zavlahy (null = zadne)
    private ScheduledFuture<?> stopTimer;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     * 
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        connect();
    }

    // pripoji se k brokeru, zacne odebirat prikazy a spusti odesilani vlhkosti
    private void connect() {
        try {
            // MemoryPersistence = nic se neuklada na disk
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID, new MemoryPersistence());
            client.connect();

            // odber prikazu, prikaz jen predame planovaci a vlakno MQTT hned uvolnime
            client.subscribe(Config.TOPIC_IN, (topic, message) -> {
                String command = new String(message.getPayload());
                scheduler.execute(() -> handleCommand(command));
            });

            // prvni odeslani hned (0), dalsi kazdych 10 sekund
            scheduler.scheduleAtFixedRate(() -> sendHumidity(), 0, 10, TimeUnit.SECONDS);
        } catch (MqttException e) {
            System.err.println("Chyba pri pripojeni: " + e.getMessage());
        }
    }

    // rozhodne, co se ma pro dany prikaz udelat
    private void handleCommand(String command) {
        switch (command) {
            case Config.REQUEST_GET_HUMIDITY:
                sendHumidity();
                break;
            case Config.REQUEST_GET_STATUS:
                sendStatus();
                break;
            case Config.REQUEST_START_IRRIGATION:
                startIrrigation();
                break;
            case Config.REQUEST_STOP_IRRIGATION:
                stopIrrigation();
                break;
            default:
                // neznamy prikaz ignorujeme
                break;
        }
    }

    // spusti zavlahu (pokud jeste nebezi) a nastavi casovac znovu na 30 sekund
    private void startIrrigation() {
        if (!irrigationSystem.isActive()) {
            irrigationSystem.activate();

            // spusteni se nepovedlo, stav neposilame
            if (irrigationSystem.hasFault()) {
                sendMessage(Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }
        }

        // stary casovac zrusime a zacneme pocitat 30 sekund od zacatku
        cancelStopTimer();
        stopTimer = scheduler.schedule(() -> stopIrrigation(), 30, TimeUnit.SECONDS);

        sendStatus();
    }

    // zastavi zavlahu, vola se z prikazu stop i z casovace
    private void stopIrrigation() {
        cancelStopTimer();

        if (irrigationSystem.isActive()) {
            irrigationSystem.deactivate();

            // zastaveni se nepovedlo, stav neposilame
            if (irrigationSystem.hasFault()) {
                sendMessage(Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }
        }

        sendStatus();
    }

    // zrusi naplanovane automaticke zastaveni, pokud nejake je
    private void cancelStopTimer() {
        if (stopTimer != null) {
            stopTimer.cancel(false);
            stopTimer = null;
        }
    }

    // odesle aktualni stav zavlahy zjisteny pres API
    private void sendStatus() {
        String status = irrigationSystem.isActive() ? "irrigation_on" : "irrigation_off";
        sendMessage(Config.RESPONSE_STATUS + ";" + status);
    }

    // precte vlhkost a odesle ji, pri poruse cidla odesle fault
    private void sendHumidity() {
        // nejdriv cteni, az potom kontrola poruchy (porucha vznika pri cteni)
        float humidity = humiditySensor.readRAWValue();

        if (humiditySensor.hasFault()) {
            sendMessage(Config.RESPONSE_FAULT + ";" + FaultType.HUMIDITY_SENSOR_FAULT);
        } else {
            sendMessage(Config.RESPONSE_HUMIDITY + ";" + humidity);
        }
    }

    // odesle text na vystupni topic
    private void sendMessage(String text) {
        try {
            client.publish(Config.TOPIC_OUT, new MqttMessage(text.getBytes()));
        } catch (MqttException e) {
            System.err.println("Chyba pri odesilani: " + e.getMessage());
        }
    }

}

package utb.fai;

import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;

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
    //private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    private ScheduledExecutorService executorService;
    private Future<?> irrigationTask;
    private final Object irrigationLock = new Object();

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
        executorService = Executors.newScheduledThreadPool(4);
        try(MqttClient client = new MqttClient(Config.BROKER, Config.CLIENT_ID)){
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            options.setAutomaticReconnect(true);
            System.out.println("Connecting to broker...");
            client.connect(options);
            System.out.println("Connected to broker! " + Config.BROKER);

            executorService.scheduleAtFixedRate(() -> {
                MqttMessage msg;
                float humidity = humiditySensor.readRAWValue();
                if(humiditySensor.hasFault()){
                    msg = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.HUMIDITY_SENSOR_FAULT).getBytes());
                }else{
                    msg = new MqttMessage((Config.RESPONSE_HUMIDITY + ";" + Float.toString(humidity)).getBytes());
                }

                try {
                    client.publish(Config.TOPIC_OUT, msg);
                } catch (MqttException e) {
                    e.printStackTrace();
                }
            }, 0, 10, TimeUnit.SECONDS);

            client.setCallback(new MqttCallback() {
                @Override 
                public void messageArrived(String topic, MqttMessage message){
                    MqttMessage response;
                    String payload = new String(message.getPayload());
                    
                    if(payload.equals(Config.REQUEST_GET_HUMIDITY)){
                        float humidityValue = humiditySensor.readRAWValue();
                        if(humiditySensor.hasFault()){
                            response = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.HUMIDITY_SENSOR_FAULT).getBytes());
                        }else{
                            response = new MqttMessage((Config.RESPONSE_HUMIDITY + ";" + Float.toString(humidityValue)).getBytes());
                        }
                        response.setQos(0);
                        response.setRetained(false);
                        try {
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                        }
                    }

                    if(payload.equals(Config.REQUEST_GET_STATUS)){
                        synchronized(irrigationLock){
                            byte[] status;
                            if(irrigationSystem.hasFault()){
                                status = (Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes();
                            }else{
                                status = (Config.RESPONSE_STATUS + ";" + (irrigationSystem.isActive() ? Config.RESPONSE_IRRIGATION_ON : Config.RESPONSE_IRRIGATION_OFF)).getBytes();
                            }
                            response = new MqttMessage(status);
                            response.setQos(1);
                            response.setRetained(false);
                            try {
                                client.publish(Config.TOPIC_OUT, response);
                            } catch (MqttException e) {
                                e.printStackTrace();
                            }
                        }  
                    }

                    if(payload.equals(Config.REQUEST_START_IRRIGATION)){
                        synchronized(irrigationLock){
                            if(irrigationSystem.hasFault()){
                                response = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes());
                                response.setQos(1);
                                response.setRetained(false);
                                try {
                                    client.publish(Config.TOPIC_OUT, response);
                                } catch (MqttException e) {
                                    e.printStackTrace();
                                }
                                return;
                            }

                            boolean isActive = irrigationSystem.isActive();
                            if(isActive){
                                if(irrigationTask != null && !irrigationTask.isDone()){
                                    irrigationTask.cancel(false);
                                }
                            }else{
                                irrigationSystem.activate();
                                if(irrigationSystem.hasFault()){
                                    response = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes());
                                    response.setQos(1);
                                    response.setRetained(false);
                                    try {
                                        client.publish(Config.TOPIC_OUT, response);
                                    } catch (MqttException e) {
                                        e.printStackTrace();
                                    }
                                    return;
                                }
                                response = new MqttMessage((Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_ON).getBytes());
                                response.setQos(0);
                                response.setRetained(false);
                                try {
                                    client.publish(Config.TOPIC_OUT, response);
                                } catch (MqttException e) {
                                    e.printStackTrace();
                                }
                                
                                irrigationTask = executorService.schedule(() -> {
                                    irrigationSystem.deactivate();
                                    if(irrigationSystem.hasFault()){
                                        MqttMessage faultResponse = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes());
                                        faultResponse.setQos(1);
                                        faultResponse.setRetained(false);
                                        try {
                                            client.publish(Config.TOPIC_OUT, faultResponse);
                                        } catch (MqttException e) {
                                            e.printStackTrace();
                                        }
                                        return;
                                    }
                                    MqttMessage msg = new MqttMessage((Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_OFF).getBytes());
                                    msg.setQos(0);
                                    msg.setRetained(false);
                                    try {
                                        client.publish(Config.TOPIC_OUT, msg);
                                    } catch (MqttException e) {
                                    }
                                }, 30, TimeUnit.SECONDS);
                            }
                        }
                    }

                    if(payload.equals(Config.REQUEST_STOP_IRRIGATION)){
                        synchronized(irrigationLock){
                            if(irrigationTask != null && !irrigationTask.isDone()){
                                irrigationTask.cancel(false);
                                irrigationTask = null;
                            }
                            if(irrigationSystem.hasFault()){
                                response = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes());
                                response.setQos(1);
                                response.setRetained(false);
                                try {
                                    client.publish(Config.TOPIC_OUT, response);
                                } catch (MqttException e) {
                                    e.printStackTrace();
                                }
                                return;
                            }

                            boolean isActive = irrigationSystem.isActive();
                            if(isActive){
                                irrigationTask = null;
                                irrigationSystem.deactivate();
                                if(irrigationSystem.hasFault()){
                                    response = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes());
                                    response.setQos(1);
                                    response.setRetained(false);
                                    try {
                                        client.publish(Config.TOPIC_OUT, response);
                                    } catch (MqttException e) {
                                        e.printStackTrace();
                                    }
                                    return;
                                }
                                response = new MqttMessage((Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_OFF).getBytes());
                                response.setQos(0);
                                response.setRetained(false);
                                try {
                                    client.publish(Config.TOPIC_OUT, response);
                                } catch (MqttException e) {
                                    e.printStackTrace();
                                }
                            }
                        }
                    }
                }

                @Override
                public void connectionLost(Throwable cause) {
                    System.out.println("MQTT connection lost: " + cause);
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                    System.out.println("The message was delivered.");
                }
            });
            
            client.subscribe(Config.TOPIC_IN);

            synchronized(client){
                client.wait();
            }
        }catch(MqttException e){
        e.printStackTrace();
        } catch (InterruptedException e) {
            e.printStackTrace();
        }finally{
            executorService.shutdown(); // Disable new tasks from being submitted
            try {
                // Wait a while for existing tasks to terminate
                if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                    executorService.shutdownNow(); // Cancel currently executing tasks
                    // Wait a while for tasks to respond to being cancelled
                    if (!executorService.awaitTermination(60, TimeUnit.SECONDS))
                        System.err.println("Pool did not terminate");
                }
            } catch (InterruptedException ie) {
                // (Re-)Cancel if current thread also interrupted
                executorService.shutdownNow();
                // Preserve interrupt status
                Thread.currentThread().interrupt();
            }
        }
    }
}

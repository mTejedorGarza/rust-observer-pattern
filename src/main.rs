// src/main.rs
use std::rc::Rc;
use tokio::sync::mpsc;
use tokio::task;


#[tokio::main]
// ----- main use -----
async fn main()  {
    observer_pattern_using_traits();
    observer_pattern_using_mpsc().await;
}

// ----- Trait Observer -----
trait Observer {
    fn update(&self, product: &str, stock: u32);
}

// ----- Subject (observable) -----
struct Product {
    name: String,
    stock: u32,
    observers: Vec<Rc<dyn Observer>>,
}

impl Product {
    fn new(name: &str, stock: u32) -> Self {
        Self {
            name: name.to_string(),
            stock,
            observers: Vec::new(),
        }
    }

    fn add_observer(&mut self, observer: Rc<dyn Observer>) {
        self.observers.push(observer);
    }

    fn set_stock(&mut self, new_stock: u32) {
        self.stock = new_stock;
        self.notify();
    }

    fn notify(&self) {
        for observer in &self.observers {
            observer.update(&self.name, self.stock);
        }
    }
}

// ----- Concrete Implementations -----
struct EmailNotifier;
impl Observer for EmailNotifier {
    fn update(&self, product: &str, stock: u32) {
        println!("[EMAIL] The product '{}' now has {} units availables.", product, stock);
    }
}

struct Logger;
impl Observer for Logger {
    fn update(&self, product: &str, stock: u32) {
        println!("[LOG] Product '{}' updated: stock = {}", product, stock);
    }
}

fn observer_pattern_using_traits() {   
    let mut product = Product::new("Laptop", 10);

    let email_notifier = Rc::new(EmailNotifier);
    let logger = Rc::new(Logger);

    product.add_observer(email_notifier);
    product.add_observer(logger);

    // Cambiamos el stock => notifica a todos los observadores
    product.set_stock(8);
    product.set_stock(5);
}


#[derive(Clone, Debug)]
struct TemperatureUpdate {
    sensor_id: String,
    value: f64,
}

// ----- Observables with asyn tasks -----
async fn logger(mut rx: mpsc::Receiver<TemperatureUpdate>) {
    while let Some(update) = rx.recv().await {
        println!("[LOG] Sensor {} -> temperatura: {}°C", update.sensor_id, update.value);
    }
}

async fn alert_system(mut rx: mpsc::Receiver<TemperatureUpdate>) {
    while let Some(update) = rx.recv().await {
        if update.value > 30.0 {
            println!("⚠️ ALERTA: Sensor {} superó los 30°C ({}°C)", update.sensor_id, update.value);
        }
    }
}

// ----- Subject (observable) -----
struct TemperatureSensor {
    id: String,
    observers: Vec<mpsc::Sender<TemperatureUpdate>>,
}

impl TemperatureSensor {
    fn new(id: &str) -> Self {
        Self {
            id: id.to_string(),
            observers: Vec::new(),
        }
    }

    fn add_observer(&mut self, observer: mpsc::Sender<TemperatureUpdate>) {
        self.observers.push(observer);
    }

    async fn set_temperature(&self, value: f64) {
        let update = TemperatureUpdate {
            sensor_id: self.id.clone(),
            value,
        };

        for obs in &self.observers {
            let _ = obs.send(update.clone()).await; 
        }
    }
}


async fn observer_pattern_using_mpsc() {
    // Create channels for observers
    let (tx_log, rx_log) = mpsc::channel(10);
    let (tx_alert, rx_alert) = mpsc::channel(10);

    // Spawn observer tasks
    task::spawn(logger(rx_log));
    task::spawn(alert_system(rx_alert));

    // Create the observable
    let mut sensor = TemperatureSensor::new("A-100");
    sensor.add_observer(tx_log);
    sensor.add_observer(tx_alert);

    // Simulate temperature changes
    sensor.set_temperature(25.0).await;
    sensor.set_temperature(28.5).await;
    sensor.set_temperature(32.1).await; 
}



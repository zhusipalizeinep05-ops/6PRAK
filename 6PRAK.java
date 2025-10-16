import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

interface ICostCalculationStrategy {
    double calculate(double distance, String travelClass, double baggageKg, Set<String> extras);
}

class PlaneStrategy implements ICostCalculationStrategy {
    private final double basePerKm = 0.1;
    private final double businessMultiplier = 2.0;
    private final double baggageFeePerKg = 0.02;
    private final double airportTax = 15.0;
    public double calculate(double distance, String travelClass, double baggageKg, Set<String> extras) {
        double cost = distance * basePerKm;
        if ("business".equalsIgnoreCase(travelClass)) cost *= businessMultiplier;
        cost += baggageKg * baggageFeePerKg;
        cost += airportTax;
        if (extras.contains("meal")) cost += 10;
        if (extras.contains("insurance")) cost += 20;
        return cost;
    }
}

class TrainStrategy implements ICostCalculationStrategy {
    private final double basePerKm = 0.03;
    private final double sleeperSurcharge = 25.0;
    private final double businessMultiplier = 1.5;
    public double calculate(double distance, String travelClass, double baggageKg, Set<String> extras) {
        double cost = distance * basePerKm;
        if ("business".equalsIgnoreCase(travelClass)) cost *= businessMultiplier;
        if (extras.contains("sleeper")) cost += sleeperSurcharge;
        if (extras.contains("insurance")) cost += 10;
        return cost;
    }
}

class BusStrategy implements ICostCalculationStrategy {
    private final double basePerKm = 0.02;
    private final double expressSurcharge = 8.0;
    public double calculate(double distance, String travelClass, double baggageKg, Set<String> extras) {
        double cost = distance * basePerKm;
        if ("express".equalsIgnoreCase(travelClass)) cost += expressSurcharge;
        if (extras.contains("insurance")) cost += 5;
        return cost;
    }
}

class FerryStrategy implements ICostCalculationStrategy {
    private final double basePerKm = 0.05;
    private final double vehicleSurcharge = 30.0;
    public double calculate(double distance, String travelClass, double baggageKg, Set<String> extras) {
        double cost = distance * basePerKm;
        if (extras.contains("vehicle")) cost += vehicleSurcharge;
        if (extras.contains("cabin")) cost += 20;
        return cost;
    }
}

class TravelBookingContext {
    private ICostCalculationStrategy strategy;
    public void setStrategy(ICostCalculationStrategy strategy) {
        this.strategy = strategy;
    }
    public double calculateTotal(double distance, String travelClass, int passengers, double baggagePerPassenger, Set<String> extras, Map<String, Double> discounts) {
        if (strategy == null) throw new IllegalStateException("Strategy not set");
        if (distance < 0 || passengers <= 0 || baggagePerPassenger < 0) throw new IllegalArgumentException("Invalid input values");
        double perPassenger = strategy.calculate(distance, travelClass, baggagePerPassenger, extras);
        double groupDiscountPercent = passengers >= 10 ? 5.0 : 0.0;
        double promoPercent = discounts.getOrDefault("promoPercent", 0.0);
        double childrenPercent = discounts.getOrDefault("childrenPercent", 0.0);
        double seniorPercent = discounts.getOrDefault("seniorPercent", 0.0);
        double fixedCoupon = discounts.getOrDefault("fixedCoupon", 0.0);
        double percentDiscount = Math.max(Math.max(promoPercent, childrenPercent), seniorPercent);
        percentDiscount = Math.max(percentDiscount, groupDiscountPercent);
        double afterPercent = perPassenger * (1.0 - percentDiscount / 100.0);
        double subtotal = afterPercent * passengers;
        subtotal = Math.max(0.0, subtotal - fixedCoupon);
        if (extras.contains("priority")) subtotal += 15.0 * passengers;
        return subtotal;
    }
}

interface IObserver {
    void update(String symbol, double price);
}

interface ISubject {
    void registerObserver(String symbol, IObserver observer, Predicate<Double> filter);
    void removeObserver(String symbol, IObserver observer);
    void notifyObservers(String symbol, double newPrice);
}

class StockExchange implements ISubject {
    private final Map<String, Double> prices = new ConcurrentHashMap<>();
    private final Map<String, List<ObserverSubscription>> subscribers = new ConcurrentHashMap<>();
    private final ExecutorService notifier = Executors.newCachedThreadPool();
    private final List<String> eventLog = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger notificationsSent = new AtomicInteger(0);
    static class ObserverSubscription {
        final IObserver observer;
        final Predicate<Double> filter;
        ObserverSubscription(IObserver observer, Predicate<Double> filter) {
            this.observer = observer;
            this.filter = filter != null ? filter : p -> true;
        }
    }
    public void addStock(String symbol, double initialPrice) {
        prices.put(symbol, initialPrice);
        subscribers.putIfAbsent(symbol, Collections.synchronizedList(new ArrayList<>()));
        log("Добавлена акция " + symbol + " начальная цена " + initialPrice);
    }
    public void updatePrice(String symbol, double newPrice) {
        if (!prices.containsKey(symbol)) {
            log("Попытка обновить неизвестную акцию " + symbol);
            return;
        }
        prices.put(symbol, newPrice);
        log("Цена акции " + symbol + " изменена на " + newPrice);
        notifyObservers(symbol, newPrice);
    }
    public void registerObserver(String symbol, IObserver observer, Predicate<Double> filter) {
        subscribers.putIfAbsent(symbol, Collections.synchronizedList(new ArrayList<>()));
        subscribers.get(symbol).add(new ObserverSubscription(observer, filter));
        log("Подписчик добавлен на " + symbol + " -> " + observer.toString());
    }
    public void removeObserver(String symbol, IObserver observer) {
        List<ObserverSubscription> list = subscribers.get(symbol);
        if (list == null) {
            log("Попытка удалить подписчика с несуществующей акции " + symbol);
            return;
        }
        list.removeIf(s -> s.observer.equals(observer));
        log("Подписчик удалён с " + symbol + " -> " + observer.toString());
    }
    public void notifyObservers(String symbol, double newPrice) {
        List<ObserverSubscription> list = subscribers.get(symbol);
        if (list == null || list.isEmpty()) {
            log("Нет подписчиков для " + symbol);
            return;
        }
        List<ObserverSubscription> copy = new ArrayList<>(list);
        for (ObserverSubscription sub : copy) {
            if (!sub.filter.test(newPrice)) continue;
            notifier.submit(() -> {
                try {
                    sub.observer.update(symbol, newPrice);
                    notificationsSent.incrementAndGet();
                } catch (Exception ex) {
                    log("Ошибка при уведомлении " + sub.observer + " для " + symbol + ": " + ex.getMessage());
                }
            });
        }
    }
    public Map<String, Double> getAllPrices() {
        return Collections.unmodifiableMap(prices);
    }
    public List<String> getEventLog() {
        return Collections.unmodifiableList(eventLog);
    }
    public int getNotificationsSent() {
        return notificationsSent.get();
    }
    public List<String> getSubscribersReport() {
        List<String> report = new ArrayList<>();
        for (Map.Entry<String, List<ObserverSubscription>> e : subscribers.entrySet()) {
            StringBuilder sb = new StringBuilder(e.getKey()).append(": ");
            for (ObserverSubscription s : e.getValue()) {
                sb.append(s.observer.toString()).append("; ");
            }
            report.add(sb.toString());
        }
        return report;
    }
    public void shutdown() {
        notifier.shutdown();
    }
    private void log(String s) {
        String ts = "[" + new Date() + "] ";
        System.out.println(ts + s);
        eventLog.add(ts + s);
    }
}

class Trader implements IObserver {
    private final String name;
    public Trader(String name) {
        this.name = name;
    }
    public void update(String symbol, double price) {
        System.out.println("Trader '" + name + "' получил обновление: " + symbol + " -> " + price);
    }
    public String toString() {
        return "Trader{" + name + "}";
    }
}

class TradingBot implements IObserver {
    private final String botName;
    private final double buyBelow;
    private final double sellAbove;
    public TradingBot(String botName, double buyBelow, double sellAbove) {
        this.botName = botName;
        this.buyBelow = buyBelow;
        this.sellAbove = sellAbove;
    }
    public void update(String symbol, double price) {
        if (price <= buyBelow) {
            System.out.println("Bot '" + botName + "' выполняет покупку " + symbol + " по цене " + price);
        } else if (price >= sellAbove) {
            System.out.println("Bot '" + botName + "' выполняет продажу " + symbol + " по цене " + price);
        } else {
            System.out.println("Bot '" + botName + "' наблюдает за " + symbol + " цена " + price);
        }
    }
    public String toString() {
        return "TradingBot{" + botName + ", buy<=" + buyBelow + ", sell>=" + sellAbove + "}";
    }
}

class EmailNotifier implements IObserver {
    private final String email;
    public EmailNotifier(String email) {
        this.email = email;
    }
    public void update(String symbol, double price) {
        System.out.println("Email отправлен на " + email + ": " + symbol + " теперь " + price);
    }
    public String toString() {
        return "EmailNotifier{" + email + "}";
    }
}

public class Main {
    private static final Scanner scanner = new Scanner(System.in);
    public static void main(String[] args) {
        System.out.println("=== Комплексное приложение: Strategy (Travel) & Observer (Stock Exchange) ===");
        while (true) {
            System.out.println();
            System.out.println("Выберите демонстрацию:");
            System.out.println("1 - Travel Booking (Strategy)");
            System.out.println("2 - Stock Exchange (Observer)");
            System.out.println("0 - Выход");
            System.out.print("Ваш выбор: ");
            String opt = scanner.nextLine().trim();
            if ("0".equals(opt)) {
                System.out.println("Завершение работы.");
                break;
            } else if ("1".equals(opt)) {
                runTravelDemo();
            } else if ("2".equals(opt)) {
                runStockDemo();
            } else {
                System.out.println("Некорректный выбор.");
            }
        }
    }

    private static void runTravelDemo() {
        TravelBookingContext ctx = new TravelBookingContext();
        Map<String, ICostCalculationStrategy> available = new LinkedHashMap<>();
        available.put("plane", new PlaneStrategy());
        available.put("train", new TrainStrategy());
        available.put("bus", new BusStrategy());
        available.put("ferry", new FerryStrategy());
        System.out.println("--- Travel Booking Demo ---");
        System.out.println("Доступные виды транспорта: " + available.keySet());
        System.out.print("Выберите транспорт (plane/train/bus/ferry): ");
        String transport = scanner.nextLine().trim().toLowerCase();
        ICostCalculationStrategy strat = available.get(transport);
        if (strat == null) {
            System.out.println("Неизвестный транспорт. Отмена.");
            return;
        }
        ctx.setStrategy(strat);
        try {
            System.out.print("Введите расстояние (км): ");
            double distance = readPositiveDouble();
            System.out.print("Класс (economy/business/express): ");
            String travelClass = scanner.nextLine().trim().toLowerCase();
            if (travelClass.isEmpty()) travelClass = "economy";
            System.out.print("Количество пассажиров: ");
            int passengers = readPositiveInt();
            System.out.print("Средний багаж на пассажира (кг): ");
            double baggage = readNonNegativeDouble();
            System.out.println("Введите дополнительные услуги через запятую (например: meal,insurance,priority,sleeper,vehicle,cabin). Пусто - нет.");
            String extrasLine = scanner.nextLine().trim();
            Set<String> extras = new HashSet<>();
            if (!extrasLine.isEmpty()) {
                for (String e : extrasLine.split(",")) extras.add(e.trim().toLowerCase());
            }
            Map<String, Double> discounts = new HashMap<>();
            System.out.print("Скидка promoPercent (процентов) или Enter: ");
            String promo = scanner.nextLine().trim();
            if (!promo.isEmpty()) discounts.put("promoPercent", Double.parseDouble(promo));
            System.out.print("Скидка childrenPercent (процентов) или Enter: ");
            String child = scanner.nextLine().trim();
            if (!child.isEmpty()) discounts.put("childrenPercent", Double.parseDouble(child));
            System.out.print("Скидка seniorPercent (процентов) или Enter: ");
            String senior = scanner.nextLine().trim();
            if (!senior.isEmpty()) discounts.put("seniorPercent", Double.parseDouble(senior));
            System.out.print("Фиксированная скидка fixedCoupon (сумма) или Enter: ");
            String coupon = scanner.nextLine().trim();
            if (!coupon.isEmpty()) discounts.put("fixedCoupon", Double.parseDouble(coupon));
            double total = ctx.calculateTotal(distance, travelClass, passengers, baggage, extras, discounts);
            System.out.printf("Итоговая стоимость для %d пассажиров: %.2f%n", passengers, total);
        } catch (IllegalArgumentException ex) {
            System.out.println("Ошибка входных данных: " + ex.getMessage());
        }
    }

    private static void runStockDemo() {
        StockExchange exchange = new StockExchange();
        exchange.addStock("AAPL", 170.0);
        exchange.addStock("MSFT", 310.0);
        exchange.addStock("TSLA", 250.0);
        Trader t1 = new Trader("Alice");
        Trader t2 = new Trader("Bob");
        TradingBot bot1 = new TradingBot("BotAlpha", 160.0, 180.0);
        EmailNotifier email1 = new EmailNotifier("trader@example.com");
        exchange.registerObserver("AAPL", t1, price -> true);
        exchange.registerObserver("MSFT", t2, price -> price > 300);
        exchange.registerObserver("TSLA", bot1, price -> true);
        exchange.registerObserver("TSLA", email1, price -> price > 200);
        exchange.registerObserver("AAPL", email1, price -> price > 165);
        System.out.println("--- Stock Exchange Demo ---");
        System.out.println("Текущие цены: " + exchange.getAllPrices());
        System.out.println("Симулируем изменения цен (несколько итераций).");
        Random rnd = new Random();
        for (int iter = 0; iter < 6; iter++) {
            for (String symbol : new ArrayList<>(exchange.getAllPrices().keySet())) {
                double current = exchange.getAllPrices().get(symbol);
                double changePercent = (rnd.nextDouble() * 10.0) - 5.0;
                double newPrice = current * (1.0 + changePercent / 100.0);
                newPrice = Math.round(newPrice * 100.0) / 100.0;
                exchange.updatePrice(symbol, newPrice);
            }
            try { Thread.sleep(400); } catch (InterruptedException ignored) {}
        }
        System.out.println("--- Отчёт подписчиков ---");
        for (String r : exchange.getSubscribersReport()) {
            System.out.println(r);
        }
        System.out.println("--- Журнал событий (последние 10) ---");
        List<String> log = exchange.getEventLog();
        int start = Math.max(0, log.size() - 10);
        for (int i = start; i < log.size(); i++) System.out.println(log.get(i));
        System.out.println("Всего асинхронных уведомлений отправлено (на момент отчёта): " + exchange.getNotificationsSent());
        exchange.shutdown();
    }

    private static int readPositiveInt() {
        while (true) {
            String s = scanner.nextLine().trim();
            try {
                int v = Integer.parseInt(s);
                if (v <= 0) throw new NumberFormatException();
                return v;
            } catch (NumberFormatException e) {
                System.out.print("Введите корректное положительное целое число: ");
            }
        }
    }

    private static double readPositiveDouble() {
        while (true) {
            String s = scanner.nextLine().trim().replace(',', '.');
            try {
                double v = Double.parseDouble(s);
                if (v <= 0) throw new NumberFormatException();
                return v;
            } catch (NumberFormatException e) {
                System.out.print("Введите корректное положительное число: ");
            }
        }
    }

    private static double readNonNegativeDouble() {
        while (true) {
            String s = scanner.nextLine().trim().replace(',', '.');
            try {
                double v = Double.parseDouble(s);
                if (v < 0) throw new NumberFormatException();
                return v;
            } catch (NumberFormatException e) {
                System.out.print("Введите корректное неотрицательное число: ");
            }
        }
    }
}
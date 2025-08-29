import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class CrptApi {

    // --- Константы API (сделал явными, но можно заменить в методе своим host при необходимости) ---
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    // промышленный контур
    private static final URI DEFAULT_API_HOST = URI.create("https://ismp.crpt.ru");
    // единый метод создания документов (pg обязателен в query)
    private static final String CREATE_DOCUMENT_PATH = "/api/v3/lk/documents/create";

    private final HttpClient httpClient = HttpClient.newBuilder()
        .connectTimeout(DEFAULT_TIMEOUT)
        .build();

    private final long windowMillis;
    private final int requestLimit;
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition slotAvailable = lock.newCondition();
    private final Deque<Long> timestamps = new ArrayDeque<>();

    /**
     * @param timeUnit     интервал, для которого задаётся лимит (секунда/минута и т.д.)
     * @param requestLimit максимальное количество запросов в одном таком интервале; > 0
     */
    public CrptApi(TimeUnit timeUnit, int requestLimit) {
        if (timeUnit == null) {
            throw new IllegalArgumentException("timeUnit == null");
        }
        if (requestLimit <= 0) {
            throw new IllegalArgumentException("requestLimit must be > 0");
        }
        this.windowMillis = timeUnit.toMillis(1);
        this.requestLimit = requestLimit;
    }

    /**
     * Единственный публичный метод по ТЗ:
     * Создание документа "Ввод в оборот. Производство РФ" через единый метод создания документов.
     * <p>
     * ВАЖНО:
     * - productGroup (pg) обязателен согласно API
     * - authToken — Bearer-токен (получается отдельной аутентификацией).
     *
     * @param document     Java-объект документа LP_INTRODUCE_GOODS (см. внутренние классы ниже)
     * @param signatureB64 Строка подписи (открепленная, base64)
     * @param productGroup Товарная группа (query ?pg=...), напр. "milk" | "shoes" | "clothes" | ...
     * @param host         Хост API (например, DEFAULT_HOST или demo: https://markirovka.demo.crpt.tech/)
     * @param authToken    Токен "Authorization: Bearer <token>"
     * @return HttpResponse<String> — тело и статус, как вернул сервер (например {"value":"<docId>"})
     */
    public HttpResponse<String> createDocument(Document document,
                                               String signatureB64,
                                               String productGroup,
                                               URI host,
                                               String authToken) throws Exception {
        Objects.requireNonNull(document, "document == null");
        if (signatureB64 == null || signatureB64.isEmpty()) {
            throw new IllegalArgumentException("signatureB64 must be non-empty base64 detached signature");
        }
        if (productGroup == null || productGroup.isBlank()) {
            throw new IllegalArgumentException("productGroup(pg) is required by API");
        }
        if (host == null) {
            host = DEFAULT_API_HOST;
        }
        if (authToken == null || authToken.isBlank()) {
            throw new IllegalArgumentException("authToken (Bearer) is required");
        }

        // Блокирующее ожидание слота, чтобы не превысить лимит
        acquirePermit();

        // 1) Сериализуем "внутренний" документ (LP_INTRODUCE_GOODS) в JSON (UTF-8)
        String productDocJson = Json.serializeDocument(document);

        // 2) Кодируем JSON документа в base64 (product_document)
        String productDocumentB64 = Base64.getEncoder().encodeToString(productDocJson.getBytes(StandardCharsets.UTF_8));

        // 3) Формируем внешний JSON для единого метода создания документов
        // {
        //   "document_format":"MANUAL",
        //   "type":"LP_INTRODUCE_GOODS",
        //   "product_document":"<base64>",
        //   "signature":"<b64>"
        // }
        String requestBody = Json.serializeCreateEnvelope(productDocumentB64, signatureB64);

        // 4) Собираем запрос: POST /api/v3/lk/documents/create?pg=<productGroup>
        URI uri = host.resolve(CREATE_DOCUMENT_PATH + "?pg=" + Url.encode(productGroup));
        HttpRequest request = HttpRequest.newBuilder(uri)
            .timeout(DEFAULT_TIMEOUT)
            .header("Content-Type", "application/json;charset=UTF-8")
            .header("Accept", "*/*")
            .header("Authorization", "Bearer " + authToken)
            .POST(HttpRequest.BodyPublishers.ofString(requestBody, StandardCharsets.UTF_8))
            .build();

        // 5) Отправляем
        return httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    // Перегрузка для простоты: хост по умолчанию — промышленный.
    public HttpResponse<String> createDocument(Document document,
                                               String signatureB64,
                                               String productGroup,
                                               String authToken) throws Exception {
        return createDocument(document, signatureB64, productGroup, DEFAULT_API_HOST, authToken);
    }


    // ------------------------ Реализация блокирующего лимитера (скользящее окно) ------------------------
    private void acquirePermit() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (true) {
                long now = System.currentTimeMillis();
                // удаляем старые метки вне окна
                while (!timestamps.isEmpty() && now - timestamps.peekFirst() >= windowMillis) {
                    timestamps.pollFirst();
                }
                if (timestamps.size() < requestLimit) {
                    timestamps.addLast(now);
                    // разбудим ожидающих, чтобы они пересчитали окно
                    slotAvailable.signalAll();
                    return;
                }
                // нужно подождать до освобождения самого раннего слота
                long earliest = timestamps.peekFirst();
                long waitMillis = Math.max(1, windowMillis - (now - earliest));
                slotAvailable.await(waitMillis, TimeUnit.MILLISECONDS);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Документ для LP_INTRODUCE_GOODS (ввод в оборот, производство РФ).
     * Поля подобраны по официальной схеме из раздела 2.2.4.1 (JSON-пример и таблица параметров). :contentReference[oaicite:2]{index=2}
     * Сохранены наиболее употребимые поля; при необходимости можно расширять — всё в одном файле.
     * <p>
     * P.S. snake_case поля в JSON-документе можно привести к camelCase (например, doc_id → docId) используя @JsonProperty
     */
    public static final class Document {
        private Description description;
        // идентификатор документа в вашей системе (если нужен)
        public String doc_id;
        // статус документа (черновик/готов и т.д.)
        public String doc_status;
        // тип (как правило "LP_INTRODUCE_GOODS")
        public String doc_type;
        // признак импорта (для РФ-производства обычно false/null)
        public Boolean importRequest;

        // Основные обязательные поля
        // ИНН собственника
        private String owner_inn;
        // ИНН участника оборота
        private String participant_inn;
        // ИНН производителя
        public String producer_inn;
        // дата производства YYYY-MM-DD
        public String production_date;
        // OWN_PRODUCTION | CONTRACT_PRODUCTION можно заменить на ENUM в будущем
        public String production_type;

        // Перечень товаров
        private List<Product> products = new ArrayList<>();

        // дата регистрации
        public String reg_date;
        // номер регистрации
        public String reg_number;

        public Document(String docType, String producerInn, String productionDate, String productionType) {
            this.doc_type = docType;
            this.producer_inn = producerInn;
            this.production_date = productionDate;
            this.production_type = productionType;
        }

        public List<Product> getProducts() {
            return products;
        }

        public void setProducts(List<Product> products) {
            this.products = products;
        }

        public String getOwner_inn() {
            return owner_inn;
        }

        public void setOwner_inn(String owner_inn) {
            this.owner_inn = owner_inn;
        }

        public String getParticipant_inn() {
            return participant_inn;
        }

        public void setParticipant_inn(String participant_inn) {
            this.participant_inn = participant_inn;
        }

        public Description getDescription() {
            return description;
        }

        public void setDescription(Description description) {
            this.description = description;
        }
    }

    public static final class Description {
        public String participantInn;

        public Description() {
        }

        public Description(String participantInn) {
            this.participantInn = participantInn;
        }
    }

    /**
     * Товар в документе ввода в оборот.
     * Используются ключевые поля из примера JSON (сертификаты опциональны). :contentReference[oaicite:3]{index=3}
     */
    public static final class Product {
        private String certificate_document;          // вид документа соответствия (опц.)
        private String certificate_document_date;     // дата док-та соответствия YYYY-MM-DD (опц.)
        private String certificate_document_number;   // номер док-та соответствия (опц.)

        private String owner_inn;                     // ИНН собственника (опц., если совпадает с owner_inn документа)
        private String producer_inn;                  // ИНН производителя (опц., если совпадает с producer_inn документа)
        private String production_date;               // YYYY-MM-DD
        private String tnved_code;                    // код ТН ВЭД
        private String uit_code;                      // КИ (если для единицы)
        private String uitu_code;                     // КИТУ (если для транспортной/групповой)

        public Product() {
        }

        public String getCertificate_document() {
            return certificate_document;
        }

        public void setCertificate_document(String certificate_document) {
            this.certificate_document = certificate_document;
        }

        public String getCertificate_document_date() {
            return certificate_document_date;
        }

        public void setCertificate_document_date(String certificate_document_date) {
            this.certificate_document_date = certificate_document_date;
        }

        public String getCertificate_document_number() {
            return certificate_document_number;
        }

        public void setCertificate_document_number(String certificate_document_number) {
            this.certificate_document_number = certificate_document_number;
        }

        public String getOwner_inn() {
            return owner_inn;
        }

        public void setOwner_inn(String owner_inn) {
            this.owner_inn = owner_inn;
        }

        public String getProducer_inn() {
            return producer_inn;
        }

        public void setProducer_inn(String producer_inn) {
            this.producer_inn = producer_inn;
        }

        public String getProduction_date() {
            return production_date;
        }

        public void setProduction_date(String production_date) {
            this.production_date = production_date;
        }

        public String getTnved_code() {
            return tnved_code;
        }

        public void setTnved_code(String tnved_code) {
            this.tnved_code = tnved_code;
        }

        public String getUit_code() {
            return uit_code;
        }

        public void setUit_code(String uit_code) {
            this.uit_code = uit_code;
        }

        public String getUitu_code() {
            return uitu_code;
        }

        public void setUitu_code(String uitu_code) {
            this.uitu_code = uitu_code;
        }
    }

    private static final class Json {

        static String serializeCreateEnvelope(String productDocumentB64, String signatureB64) {
            StringBuilder sb = new StringBuilder(256);
            sb.append('{');
            field(sb, "document_format", "MANUAL").append(',');
            field(sb, "type", "LP_INTRODUCE_GOODS").append(',');
            field(sb, "product_document", productDocumentB64).append(',');
            field(sb, "signature", signatureB64);
            sb.append('}');
            return sb.toString();
        }

        static String serializeDocument(Document d) {
            StringBuilder sb = new StringBuilder(1024);
            sb.append('{');

            // description
            if (d.getDescription() != null) {
                quote(sb, "description").append(':').append('{');
                if (d.getDescription().participantInn != null) {
                    field(sb, "participantInn", d.getDescription().participantInn);
                }
                sb.append('}');
                comma(sb);
            }

            // простые строки/булевые
            writeIfNotNull(sb, "doc_id", d.doc_id);
            writeIfNotNull(sb, "doc_status", d.doc_status);
            writeIfNotNull(sb, "doc_type", d.doc_type);
            writeIfNotNull(sb, "importRequest", d.importRequest);

            writeIfNotNull(sb, "owner_inn", d.getOwner_inn());
            writeIfNotNull(sb, "participant_inn", d.getParticipant_inn());
            writeIfNotNull(sb, "producer_inn", d.producer_inn);
            writeIfNotNull(sb, "production_date", d.production_date);
            writeIfNotNull(sb, "production_type", d.production_type);

            // products
            if (d.getProducts() != null) {
                quote(sb, "products").append(':').append('[');
                boolean first = true;
                for (Product p : d.getProducts()) {
                    if (!first) {
                        sb.append(',');
                    }
                    first = false;
                    serializeProduct(sb, p);
                }
                sb.append(']');
                comma(sb);
            }

            writeIfNotNull(sb, "reg_date", d.reg_date);
            writeIfNotNull(sb, "reg_number", d.reg_number);

            // удалить хвостовую запятую, если она есть
            trimComma(sb);
            sb.append('}');
            return sb.toString();
        }

        private static void serializeProduct(StringBuilder sb, Product p) {
            sb.append('{');
            boolean wrote = false;
            wrote |= writeIfNotNull(sb, "certificate_document", p.getCertificate_document());
            wrote |= writeIfNotNull(sb, "certificate_document_date", p.getCertificate_document_date());
            wrote |= writeIfNotNull(sb, "certificate_document_number", p.getCertificate_document_number());

            wrote |= writeIfNotNull(sb, "owner_inn", p.getOwner_inn());
            wrote |= writeIfNotNull(sb, "producer_inn", p.getProducer_inn());
            wrote |= writeIfNotNull(sb, "production_date", p.getProduction_date());
            wrote |= writeIfNotNull(sb, "tnved_code", p.getTnved_code());
            wrote |= writeIfNotNull(sb, "uit_code", p.getUit_code());
            wrote |= writeIfNotNull(sb, "uitu_code", p.getUitu_code());

            if (wrote && sb.charAt(sb.length() - 1) == ',') {
                sb.setLength(sb.length() - 1);
            }
            sb.append('}');
        }

        private static boolean writeIfNotNull(StringBuilder sb, String name, String value) {
            if (value == null) {
                return false;
            }
            field(sb, name, value).append(',');
            return true;
        }

        private static void writeIfNotNull(StringBuilder sb, String name, Boolean value) {
            if (value == null) {
                return;
            }
            quote(sb, name).append(':').append(value ? "true" : "false").append(',');
        }

        private static StringBuilder field(StringBuilder sb, String name, String value) {
            quote(sb, name).append(':');
            quote(sb, value);
            return sb;
        }

        private static StringBuilder quote(StringBuilder sb, String s) {
            sb.append('"');
            if (s != null) {
                for (int i = 0; i < s.length(); i++) {
                    char c = s.charAt(i);
                    switch (c) {
                        case '"':
                            sb.append("\\\"");
                            break;
                        case '\\':
                            sb.append("\\\\");
                            break;
                        case '\b':
                            sb.append("\\b");
                            break;
                        case '\f':
                            sb.append("\\f");
                            break;
                        case '\n':
                            sb.append("\\n");
                            break;
                        case '\r':
                            sb.append("\\r");
                            break;
                        case '\t':
                            sb.append("\\t");
                            break;
                        default:
                            if (c < 0x20) {
                                sb.append(String.format("\\u%04x", (int) c));
                            } else {
                                sb.append(c);
                            }
                    }
                }
            }
            sb.append('"');
            return sb;
        }

        private static void comma(StringBuilder sb) {
            if (!sb.isEmpty() && sb.charAt(sb.length() - 1) != '{' && sb.charAt(sb.length() - 1) != '[') {
                if (sb.charAt(sb.length() - 1) != ',') {
                    sb.append(',');
                }
            }
        }

        private static void trimComma(StringBuilder sb) {
            if (!sb.isEmpty() && sb.charAt(sb.length() - 1) == ',') {
                sb.setLength(sb.length() - 1);
            }
        }
    }

    // --- URL-encoding для pg ---
    private static final class Url {
        static String encode(String s) {
            StringBuilder sb = new StringBuilder(s.length() + 8);
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                if (isUnreserved(c)) {
                    sb.append(c);
                } else {
                    byte[] bytes = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
                    for (byte b : bytes) {
                        sb.append('%');
                        String hex = Integer.toHexString(b & 0xFF).toUpperCase();
                        if (hex.length() == 1) {
                            sb.append('0');
                        }
                        sb.append(hex);
                    }
                }
            }
            return sb.toString();
        }

        private static boolean isUnreserved(char c) {
            return (c >= 'A' && c <= 'Z') ||
                   (c >= 'a' && c <= 'z') ||
                   (c >= '0' && c <= '9') ||
                   c == '-' || c == '.' || c == '_' || c == '~';
        }
    }

    public static void main(String[] args) throws Exception {
        CrptApi api = new CrptApi(TimeUnit.MINUTES, 10);

        // Собираем документ
        Document doc = new Document("LP_INTRODUCE_GOODS", "7700000000", "2025-08-29", "OWN_PRODUCTION");
        doc.setOwner_inn("7700000000");
        doc.setParticipant_inn("7700000000");
        doc.setDescription(new Description("7700000000"));

        Product product = new Product();
        product.setProduction_date("2025-08-29");
        product.setTnved_code("6401100000");
        product.setUit_code("010463003407002921wskg1E44R1qym2406401");
        doc.getProducts().add(product);

        // подпись в base64
        String signatureB64 = "BASE64_SIGNATURE_HERE";
        String bearer = "YOUR_TOKEN_HERE";
        String pg = "shoes";

        // Отправка (закомментировано, т.к. нужны реальные токен/подпись)
        // HttpResponse<String> resp = api.createDocument(doc, signatureB64, pg, bearer);
        // System.out.println(resp.statusCode() + " " + resp.body());
    }
}

(ns benchmark.datomic
  "Benchmarks keeping a query's answer current: datomic's peer api recomputing
  it from scratch, against a wizard circuit maintaining it incrementally.

  Datomic runs on a postgres-backed storage, the circuit on rocksdb storage, so
  both sides pay for durable storage rather than one of them running in memory.

  Prerequisites for the postgres side:

    1. A postgres reachable with the credentials below, with datomic's storage
       table installed (datomic distribution ships bin/sql/postgres-db.sql and
       postgres-table.sql).
    2. A datomic transactor running against it, i.e. a properties file with
       protocol=sql and sql-url=jdbc:postgresql://.../datomic
    3. The postgres jdbc driver on the classpath - see the :bench alias.

  Configuration comes from the environment, see `config`:

    DATOMIC_PG_HOST DATOMIC_PG_PORT DATOMIC_PG_DB
    DATOMIC_PG_USER DATOMIC_PG_PASSWORD
    DATOMIC_DB_NAME WIZARD_CIRCUIT_DIR

  Set DATOMIC_URI directly to override the whole uri - pointing it at a
  datomic:mem:// uri is a quick way to smoke test the harness itself without
  standing up postgres, though the resulting numbers are not a comparison of
  two durable stores.

  Usage:

    clojure -M:bench                        ; default run, prints a table
    clojure -M:bench --batches 20 --batch-size 500
    clojure -M:bench --storage atom      ; in-memory circuit state
    clojure -M:bench --csv results.csv

  From a repl call run-and-report, not -main:

    (run-and-report {:batches 5 :batch-size 200 :storage :atom})"
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datomic.api :as d]
   [wizard.circuit.core :as circuit]
   [wizard.circuit.state :as c.state]
   [wizard.core :as core]))

;; ---------------------------------------------------------------- config

(defn- env [k default]
  (or (System/getenv k) default))

(defn config [& [opts]]
  (let [host (env "DATOMIC_PG_HOST" "localhost")
        port (env "DATOMIC_PG_PORT" "5432")
        pg-db (env "DATOMIC_PG_DB" "datomic")
        user (env "DATOMIC_PG_USER" "datomic")
        password (env "DATOMIC_PG_PASSWORD" "datomic")
        db-name (env "DATOMIC_DB_NAME" "wizard-bench")]
    {:datomic-uri (if (true? (:in-memory-datomic? opts))
                    "datomic:mem://benchmark"
                    (env "DATOMIC_URI"
                         (format "datomic:sql://%s?jdbc:postgresql://%s:%s/%s?user=%s&password=%s"
                                 db-name host port pg-db user password)))
     :circuit-dir (env "WIZARD_CIRCUIT_DIR" "./benchmark/datomic/circuit-data")}))

;; ------------------------------------------------------------------ data

(def schema
  [{:db/ident :person/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :person/age
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}
   {:db/ident :person/employer
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/one}
   {:db/ident :company/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}])

(def default-query
  '[:find ?p ?cname
    :where
    [?p :person/employer ?c]
    [?p :person/age ?age]
    [(> ?age 30)]
    [?c :company/name ?cname]])

(defn company-tx
  "Companies are transacted once up front; people are then spread across them."
  [n]
  (mapv (fn [i] {:company/name (str "company-" i)}) (range n)))

(defn person-batch
  "One batch of people, deterministic in `batch` so runs are comparable. Roughly
  half fall on either side of the query's age predicate."
  [{:keys [batch batch-size companies]}]
  (mapv (fn [i]
          (let [id (+ (* batch batch-size) i)]
            {:person/name (str "person-" id)
             :person/age (+ 20 (mod (* 7 id) 40))
             :person/employer [:company/name (str "company-" (mod id companies))]}))
        (range batch-size)))

;; -------------------------------------------------------------- plumbing

(defn ->circuit-datoms
  "Datomic tx-data carries attribute ids; the circuit matches on idents."
  [db tx-data]
  (mapv (fn [[e a v tx added?]]
          [e (d/ident db a) v tx added?])
        tx-data))

(defn open-datomic
  "Creates (if needed) and connects to the benchmark database, starting from a
  clean slate so repeated runs are comparable."
  [{:keys [datomic-uri]}]
  (try
    (d/delete-database datomic-uri)
    (d/create-database datomic-uri)
    (let [conn (d/connect datomic-uri)]
      @(d/transact conn schema)
      conn)
    (catch Exception e
      (throw (ex-info (str "Could not reach datomic at " datomic-uri
                           " - is the transactor running against postgres?")
                      {:uri datomic-uri}
                      e)))))

(def storage-types
  {:rocksdb :wizard.storage/rocksdb
   :atom :wizard.storage/atom})

(defn open-circuit
  "Builds a circuit for query on the given storage (:rocksdb or :atom).
  create-circuit insists on an empty directory, so any data from a previous run
  is cleared first - the circuit definition is written there either way, only
  the circuit's state lives in memory under :atom."
  [{:keys [circuit-dir]} query storage]
  (let [dir (io/file circuit-dir)]
    (when (.exists dir)
      (run! io/delete-file (reverse (file-seq dir))))
    (core/create-circuit {:id "datomic-bench"
                          :directory circuit-dir
                          :storage-type (or (storage-types storage)
                                           (throw (ex-info "Unknown storage"
                                                           {:storage storage
                                                            :known (keys storage-types)})))
                          :query query})))

(defmacro ^:private timed
  "Returns [result elapsed-ms]."
  [& body]
  `(let [start# (System/nanoTime)
         res# (do ~@body)]
     [res# (/ (- (System/nanoTime) start#) 1e6)]))

;; ------------------------------------------------------------- benchmark

(defn run-batch
  "Transacts one batch into datomic, then measures both ways of getting the
  current answer: a full d/q recompute, and an incremental circuit update."
  [conn circuit query {:keys [verify?] :as opts}]
  (let [[{:keys [db-after tx-data]} tx-ms] (timed @(d/transact conn (person-batch opts)))
        [datomic-res datomic-ms] (timed (d/q query db-after))
        datoms (->circuit-datoms db-after tx-data)
        [_ circuit-ms] (timed (circuit/transact circuit datoms))
        [circuit-res read-ms] (timed (circuit/get-result circuit))
        row {:batch (:batch opts)
             :datoms (count datoms)
             :rows (count datomic-res)
             :tx-ms tx-ms
             :datomic-q-ms datomic-ms
             :circuit-update-ms circuit-ms
             :circuit-read-ms read-ms}]
    (cond-> row
      verify? (assoc :agrees? (= (set datomic-res) (set circuit-res))))))

(defn run
  "Runs `batches` batches of `batch-size` people each, returning one row per
  batch. With :verify? each row also records whether the two sides agreed - a
  benchmark of a wrong answer is not worth much, but it does cost a full
  recompute, so turn it off when timing larger runs."
  [& {:keys [batches batch-size companies query storage verify? in-memory-datomic?]
      :or {batches 10 batch-size 200 companies 20 query default-query
           storage :rocksdb verify? true}}]
  (let [cfg (config {:in-memory-datomic? in-memory-datomic?})
        conn (open-datomic cfg)
        circuit (open-circuit cfg query storage)]
    (println (format "datomic: %s\ncircuit: %s storage"
                     (:datomic-uri cfg) (name storage)))
    (try
      ;; the company datoms are part of the circuit's input too
      (let [{:keys [db-after tx-data]} @(d/transact conn (company-tx companies))]
        (circuit/transact circuit (->circuit-datoms db-after tx-data)))
      (vec
       (for [batch (range batches)]
         (let [row (run-batch conn circuit query
                              {:batch batch
                               :batch-size batch-size
                               :companies companies
                               :verify? verify?})]
           (printf "  batch %d/%d: datomic %.1f ms, circuit %.1f ms%n"
                   (inc batch) batches (:datomic-q-ms row) (:circuit-update-ms row))
           (flush)
           row)))
      (finally
        (c.state/close (:circuit-state circuit))
        (d/release conn)))))

;; ---------------------------------------------------------------- report

(def ^:private columns
  [:batch :datoms :rows :tx-ms :datomic-q-ms :circuit-update-ms :circuit-read-ms :agrees?])

(defn print-table [rows]
  (let [hdr (mapv name columns)
        fmt (fn [v] (if (double? v) (format "%.2f" v) (str v)))
        widths (mapv (fn [c h] (apply max (count h) (map #(count (fmt (get % c))) rows)))
                     columns hdr)
        line (fn [cells] (println (str/join "  " (mapv #(format (str "%" %2 "s") %1 %2) cells widths))))]
    (line hdr)
    (line (mapv #(apply str (repeat % "-")) widths))
    (doseq [r rows]
      (line (mapv #(fmt (get r %)) columns)))
    (let [total (fn [k] (reduce + (keep k rows)))]
      (println)
      (println (format "totals over %d batches: datomic recompute %.1f ms, circuit update %.1f ms, circuit read %.1f ms"
                       (count rows)
                       (total :datomic-q-ms)
                       (total :circuit-update-ms)
                       (total :circuit-read-ms)))
      (when-let [bad (seq (remove #(or (nil? (:agrees? %)) (:agrees? %)) rows))]
        (println (format "WARNING: %d batches disagreed with datomic: %s"
                         (count bad) (str/join ", " (map :batch bad))))))))

(defn write-csv [path rows]
  (with-open [w (io/writer path)]
    (.write w (str (str/join "," (map name columns)) "\n"))
    (doseq [r rows]
      (.write w (str (str/join "," (map #(get r %) columns)) "\n")))))

(defn- parse-args [args]
  (into {} (map (fn [[k v]] [(keyword (str/replace k #"^--" "")) v]))
        (partition 2 args)))

(defn run-and-report
  [{:keys [csv] :as opts}]
  (let [rows (run (dissoc opts :csv))]
    (print-table rows)
    (when csv
      (write-csv csv rows)
      (println "wrote" csv))
    rows))

(defn -main [& args]
  (let [{:keys [batches batch-size companies storage csv verify in-memory-datomic]} (parse-args args)]
    (run-and-report
     {:batches (if batches (parse-long batches) 10)
      :batch-size (if batch-size (parse-long batch-size) 200)
      :companies (if companies (parse-long companies) 20)
      :storage (if storage (keyword storage) :rocksdb)
      :verify? (not= "false" verify)
      :in-memory-datomic? (parse-boolean (or in-memory-datomic "false"))
      :csv csv})
    (flush)
    ;; the peer keeps non-daemon threads alive; without this the jvm sits for
    ;; minutes after the run is done. Passing true also shuts down clojure's
    ;; agent pools, which is why this belongs in -main and nowhere else.
    (d/shutdown true)))

(comment
  (require '[clj-async-profiler.core :as prof])

  (prof/serve-ui 8080)
  ;; from a repl use run-and-report - (-main ...) kills the agent pools and
  ;; takes cider down with them
  (run-and-report {:storage :atom :batches 10 :batch-size 5000
                   :in-memory-datomic? true})

  (prof/profile {:event :cpu}
   (run-and-report {:batches 10 :batch-size 50000
                    :storage :rocksdb})))

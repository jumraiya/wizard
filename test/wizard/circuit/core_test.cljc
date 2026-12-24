(ns wizard.circuit.core-test
  "Exercises every method of the wizard.circuit.core/Circuit protocol against
  each storage backend.

  The backends are meant to be interchangeable behind the protocol, so each
  method is checked on all of them rather than on whichever one happens to be
  convenient. sync-data-source and initialize need a real data source, so those
  run against an in-memory datomic."
  (:require
   [clojure.test :refer [deftest is testing]]
   #?(:clj [datomic.api :as d])
   #?(:clj [matcher-combinators.test])
   [wizard.circuit.core :as circuit]
   [wizard.circuit.state :as c.state]
   #?(:clj [wizard.core :as core])
   #?(:clj [wizard.data-source :as d.src]))
  #?(:clj
     (:import
      (java.nio.file
       Files)
      (java.nio.file.attribute
       FileAttribute)
      (java.util
       UUID))))

#?(:clj
   (do

     (def storage-types
       [:wizard.storage/atom
        :wizard.storage/rocksdb])

     (def schema
       [{:db/ident :person/name
         :db/valueType :db.type/string
         :db/cardinality :db.cardinality/one
         :db/unique :db.unique/identity}
        {:db/ident :person/age
         :db/valueType :db.type/long
         :db/cardinality :db.cardinality/one}])

     (def query
       '[:find ?e ?n
         :where
         [?e :person/name ?n]])

     (defn- temp-dir []
       (let [f (.toFile (Files/createTempDirectory
                         "wizard-circuit-core-test"
                         (make-array FileAttribute 0)))]
         (.deleteOnExit f)
         (.getAbsolutePath f)))

     (defn- with-circuit
       "Builds a circuit on `storage` alongside a fresh in-memory datomic, hands
       both to f as a map of :circuit, :conn, :source and :directory, and tears
       everything down afterwards."
       [storage f]
       (let [uri (str "datomic:mem://circuit-core-" (UUID/randomUUID))
             dir (temp-dir)]
         (try
           (d/create-database uri)
           (let [conn (d/connect uri)
                 _ @(d/transact conn schema)
                 circuit (core/create-circuit {:id "circuit-core-test"
                                               :directory dir
                                               :storage-type storage
                                               :query query})]
             (try
               (f {:circuit circuit
                   :conn conn
                   :source (d.src/datomic-source conn)
                   :directory dir})
               (finally
                 (c.state/close (:circuit-state circuit)))))
           (finally
             (d/delete-database uri)))))

     (defn- for-each-storage
       "Calls f with the fixture map once per backend."
       [f]
       (doseq [storage storage-types]
         (testing (name storage)
           (with-circuit storage f))))

     (deftest get-query-test
       (for-each-storage
        (fn [{:keys [circuit]}]
          (is (= query (circuit/get-query circuit))
              "the query create-circuit was given is readable back off the circuit"))))

     (deftest verify-circuit-fn-test
       (for-each-storage
        (fn [{:keys [circuit directory]}]
          (let [fn-body (slurp (str directory "/circuit.cljc"))]
            (is (true? (circuit/verify-circuit-fn circuit fn-body))
                "the stored circuit fn matches the recorded sha")
            (is (false? (circuit/verify-circuit-fn circuit (str "(do " fn-body " nil)")))
                "a modified circuit fn does not match")))))

     (deftest record-circuit-fn-test
       (for-each-storage
        (fn [{:keys [circuit directory]}]
          ;; create-circuit already records the sha, and a circuit's fn is meant
          ;; to be fixed for its lifetime, so recording a second time is refused
          (is (thrown? Exception
                       (circuit/record-circuit-fn
                        circuit query (slurp (str directory "/circuit.cljc"))))
              "re-recording the circuit fn is refused"))))

     (deftest transact-test
       (for-each-storage
        (fn [{:keys [circuit]}]
          (testing "returns the delta for the rows it changed"
            (is (= #{[1 "ada" true]}
                   (into #{} (circuit/transact circuit [[1 :person/name "ada" 100 true]]))))
            (is (= #{[2 "bob" true]}
                   (into #{} (circuit/transact circuit [[2 :person/name "bob" 101 true]]))))
            (testing "including retractions"
              (is (= #{[1 "ada" false]}
                     (into #{} (circuit/transact circuit [[1 :person/name "ada" 102 false]]))))))
          (testing "a datom the query does not match produces no delta"
            (is (empty? (circuit/transact circuit [[3 :person/age 42 103 true]])))))))

     (deftest get-result-test
       (for-each-storage
        (fn [{:keys [circuit]}]
          (is (empty? (circuit/get-result circuit))
              "a circuit that has seen no data has an empty result")
          (circuit/transact circuit [[1 :person/name "ada" 100 true]
                                     [2 :person/name "bob" 100 true]])
          (is (= #{[1 "ada"] [2 "bob"]} (into #{} (circuit/get-result circuit))))
          (testing "retracted rows leave the result"
            (circuit/transact circuit [[1 :person/name "ada" 101 false]])
            (is (= #{[2 "bob"]} (into #{} (circuit/get-result circuit))))))))

     (deftest get-result-count-test
       (for-each-storage
        (fn [{:keys [circuit]}]
          (is (zero? (circuit/get-result-count circuit))
              "a circuit that has seen no data has an empty result")
          (circuit/transact circuit [[1 :person/name "ada" 100 true]
                                     [2 :person/name "bob" 100 true]])
          (is (= 2 (circuit/get-result-count circuit)))
          (testing "a datom the query does not match does not change the count"
            (circuit/transact circuit [[3 :person/age 42 101 true]])
            (is (= 2 (circuit/get-result-count circuit))))
          (testing "retracted rows are not counted"
            (circuit/transact circuit [[1 :person/name "ada" 102 false]])
            (is (= 1 (circuit/get-result-count circuit)))))))

     (deftest get-result-range-test
       (for-each-storage
        (fn [{:keys [circuit]}]
          (let [range-of (fn [from to] (into [] (circuit/get-result-range circuit from to)))
                at (fn [key] (into [] (circuit/get-result-range circuit key)))]
            (is (= [] (range-of [1 "p1"] [9 "p9"]))
                "an empty view has nothing in any range")
            (is (= [] (range-of [1] [9]))
                "including for a partial key, which has no row to pad against")
            (circuit/transact circuit
                              (vec (for [i (range 1 6)]
                                     [i :person/name (str "p" i) 100 true])))
            (testing "bounds are inclusive at both ends"
              (is (= [[2 "p2"] [3 "p3"] [4 "p4"]] (range-of [2 "p2"] [4 "p4"]))))
            (testing "a range covering everything returns the whole result, in order"
              (is (= [[1 "p1"] [2 "p2"] [3 "p3"] [4 "p4"] [5 "p5"]]
                     (range-of [1 "p1"] [5 "p5"]))))
            (testing "a single-row range"
              (is (= [[3 "p3"]] (range-of [3 "p3"] [3 "p3"]))))
            (testing "a range past the end of the result is empty"
              (is (= [] (range-of [6 "p6"] [9 "p9"]))))
            (testing ":* stands in for a trailing column"
              (is (= [[2 "p2"] [3 "p3"] [4 "p4"]] (range-of [2 :*] [4 :*]))))
            (testing "a short key is padded, so a prefix selects every row beneath it"
              (is (= [[2 "p2"] [3 "p3"]] (range-of [2] [3])))
              (is (= [[3 "p3"]] (at [3])))
              (is (= [] (at [9]))
                  "a prefix matching no row returns nothing"))
            (testing "the one-arity form looks up a single key"
              (is (= [[3 "p3"]] (at [3 "p3"])))
              (is (= [[3 "p3"]] (at [3 :*]))
                  ":* stands in for the trailing column here too")
              (is (= [] (at [9 "p9"]))
                  "a key that is not in the result returns nothing"))
            (testing "retracted rows leave the range"
              (circuit/transact circuit [[3 :person/name "p3" 101 false]])
              (is (= [[1 "p1"] [2 "p2"] [4 "p4"] [5 "p5"]]
                     (range-of [1 "p1"] [5 "p5"])))
              (is (= [] (at [3 "p3"]))
                  "and are gone from a single-key lookup"))))))

     (deftest get-result-index-range-test
       (for-each-storage
        (fn [{:keys [circuit]}]
          (let [slice-of (fn
                           ([start] (into [] (circuit/get-result-index-range circuit start)))
                           ([start end] (into [] (circuit/get-result-index-range
                                                  circuit start end))))]
            (is (= [] (slice-of 0))
                "an empty result has nothing at any index")
            (circuit/transact circuit
                              (vec (for [i (range 1 6)]
                                     [i :person/name (str "p" i) 100 true])))
            (testing "end is exclusive, and rows come back in result order"
              (is (= [[1 "p1"] [2 "p2"]] (slice-of 0 2)))
              (is (= [[3 "p3"] [4 "p4"]] (slice-of 2 4))))
            (testing "the one-arity form runs to the end of the result"
              (is (= [[1 "p1"] [2 "p2"] [3 "p3"] [4 "p4"] [5 "p5"]] (slice-of 0)))
              (is (= [[4 "p4"] [5 "p5"]] (slice-of 3)))
              (is (= [] (slice-of 5))
                  "starting at the count is an empty slice, not an error"))
            (testing "an empty slice"
              (is (= [] (slice-of 2 2))))
            (testing "retracted rows shift the ones after them"
              (circuit/transact circuit [[3 :person/name "p3" 101 false]])
              (is (= [[1 "p1"] [2 "p2"] [4 "p4"] [5 "p5"]] (slice-of 0)))
              (is (= [[4 "p4"]] (slice-of 2 3))))))))

     (deftest get-last-processed-tx-id-test
       (for-each-storage
        (fn [{:keys [circuit conn source]}]
          (is (nil? (circuit/get-last-processed-tx-id circuit))
              "nothing has been processed yet")
          (let [{:keys [tx-data]} @(d/transact conn [{:person/name "ada"}])
                tx-id (nth (first tx-data) 3)]
            (circuit/initialize circuit source)
            (is (= tx-id (circuit/get-last-processed-tx-id circuit))
                "the id of the last datomic transaction fed through the circuit")))))

     (deftest initialize-test
       (for-each-storage
        (fn [{:keys [circuit conn source]}]
          ;; initialize backfills a circuit from a data source that already holds
          ;; data, rather than replaying transactions one at a time
          (let [{:keys [db-after]} @(d/transact conn [{:person/name "ada" :person/age 36}
                                                      {:person/name "bob" :person/age 22}])]
            (circuit/initialize circuit source)
            (is (= (into #{} (d/q query db-after))
                   (into #{} (circuit/get-result circuit)))
                "the circuit agrees with the source it was built from")))))

     (deftest sync-data-source-test
       (for-each-storage
        (fn [{:keys [circuit conn source]}]
          (let [_ @(d/transact conn [{:person/name "ada"}])
                _ (circuit/initialize circuit source)
                ;; sync picks up only what landed after the last processed tx
                {:keys [db-after]} @(d/transact conn [{:person/name "bob"}
                                                      {:person/name "cy"}])]
            (circuit/sync-data-source circuit source)
            (is (= (into #{} (d/q query db-after))
                   (into #{} (circuit/get-result circuit)))
                "the circuit has caught up with the source")
            (testing "syncing again with nothing new changes nothing"
              (let [before (into #{} (circuit/get-result circuit))]
                (circuit/sync-data-source circuit source)
                (is (= before (into #{} (circuit/get-result circuit))))))))))))

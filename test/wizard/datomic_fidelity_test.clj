(ns wizard.datomic-fidelity-test
  "Fidelity tests for the datomic data source.

  A circuit is only useful if the result set it maintains incrementally is the
  same one the data source would compute from scratch. Each case here replays a
  series of transactions against both a datomic connection and a circuit built
  for the same query, and after *every* transaction asserts that the circuit's
  result set equals (d/q query db)."
  (:require
   [clojure.test :refer [deftest is testing]]
   [datomic.api :as d]
   [wizard.circuit.core :as circuit]
   [wizard.circuit.state :as c.state]
   [wizard.core :as core])
  (:import
   (java.nio.file
    Files)
   (java.nio.file.attribute
    FileAttribute)
   (java.util
    UUID)))

(def schema
  [{:db/ident :person/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :person/age
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}
   {:db/ident :person/friend
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/many}
   {:db/ident :person/employer
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/one}
   {:db/ident :company/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}])

(defn- temp-dir []
  (let [f (.toFile (Files/createTempDirectory
                    "wizard-fidelity-test"
                    (make-array FileAttribute 0)))]
    (.deleteOnExit f)
    (.getAbsolutePath f)))

(defn- ->circuit-datoms
  "Datomic tx-data carries attribute ids; the circuit matches on idents. This is
  the same conversion wizard.circuit.core/sync does when it pulls from the log."
  [db tx-data]
  (mapv (fn [[e a v tx added?]]
          [e (d/ident db a) v tx added?])
        tx-data))

(defn- query-source [query rules db]
  (if rules
    (d/q query db rules)
    (d/q query db)))

(def storage-types
  [:wizard.storage/atom
   :wizard.storage/rocksdb])

(defn- check-storage
  "Replays txes against a fresh datomic db and against a circuit on one storage
  backend, comparing both result sets after each transaction.

  Both sides are normalised to a plain set: d/q answers a non-aggregate query
  with a set but an aggregate one with a vector, and the circuit's view is a
  sorted set, none of which compare equal to each other by value."
  [storage {:keys [case query rules txes]}]
  (let [uri (str "datomic:mem://fidelity-" (UUID/randomUUID))]
    (try
      (d/create-database uri)
      (let [conn (d/connect uri)]
        @(d/transact conn schema)
        (let [circuit (core/create-circuit {:id case
                                            :directory (temp-dir)
                                            :storage-type storage
                                            :query query
                                            :rules rules})]
          (try
            (doseq [[i tx] (map-indexed vector txes)]
              (let [{:keys [db-after tx-data]} @(d/transact conn tx)]
                (circuit/transact circuit (->circuit-datoms db-after tx-data))
                (testing (str "after tx " i)
                  (is (= (into #{} (query-source query rules db-after))
                         (into #{} (circuit/get-result circuit)))))))
            (finally
              (c.state/close (:circuit-state circuit))))))
      (finally
        (d/delete-database uri)))))

(defn check-fidelity
  "Checks a case against every storage backend, so a divergence that only shows
  up on durable storage is not missed."
  [case-map]
  (doseq [storage storage-types]
    (testing (name storage)
      (check-storage storage case-map))))

(deftest join-with-predicate-fidelity
  (check-fidelity
   {:case "join-with-predicate"
    :query '[:find ?p ?f
             :where
             [?p :person/friend ?f]
             [?f :person/age ?age]
             [(> ?age 30)]]
    :txes [;; ada is over 30, so both friendships qualify
           [{:db/id "ada" :person/name "ada" :person/age 36}
            {:db/id "bob" :person/name "bob" :person/age 22 :person/friend "ada"}
            {:db/id "cy" :person/name "cy" :person/age 44 :person/friend "ada"}]
           ;; dee is unrelated to the join
           [{:db/id "dee" :person/name "dee" :person/age 31}]
           ;; bob befriends dee, who also qualifies
           [[:db/add [:person/name "bob"] :person/friend [:person/name "dee"]]]
           ;; ada's age drops below the predicate, dropping two rows
           [[:db/add [:person/name "ada"] :person/age 29]]
           ;; and back up, crossing the predicate boundary exactly
           [[:db/add [:person/name "ada"] :person/age 30]]
           [[:db/add [:person/name "ada"] :person/age 37]]
           ;; retracting the friendship drops the row without touching ages
           [[:db/retract [:person/name "cy"] :person/friend [:person/name "ada"]]]]}))

(deftest negation-fidelity
  (check-fidelity
   {:case "negation"
    :query '[:find ?p
             :where
             [?p :person/name _]
             (not-join [?p]
                       [?p :person/friend _])]
    :txes [[{:db/id "ada" :person/name "ada"}
            {:db/id "bob" :person/name "bob" :person/friend "ada"}]
           ;; cy has no friends yet, so cy joins the result
           [{:db/id "cy" :person/name "cy"}]
           ;; ... until cy befriends ada
           [[:db/add [:person/name "cy"] :person/friend [:person/name "ada"]]]
           ;; retracting it puts cy back
           [[:db/retract [:person/name "cy"] :person/friend [:person/name "ada"]]]]}))

(deftest rules-fidelity
  (check-fidelity
   {:case "rules"
    :query '[:find ?p ?c
             :in $ %
             :where
             (works-with-adult ?p ?c)]
    :rules '[[(adult ?p)
              [?p :person/age ?age]
              [(>= ?age 18)]]
             [(works-with-adult ?p ?c)
              [?p :person/employer ?c]
              [?f :person/employer ?c]
              (adult ?f)]]
    :txes [[{:db/id "acme" :company/name "acme"}
            {:db/id "ada" :person/name "ada" :person/age 36 :person/employer "acme"}]
           ;; a minor at acme does not make anyone qualify on their own
           [{:db/id "kid" :person/name "kid" :person/age 12
             :person/employer [:company/name "acme"]}]
           ;; bob is an adult at acme, so everyone at acme now qualifies
           [{:db/id "bob" :person/name "bob" :person/age 22
             :person/employer [:company/name "acme"]}]
           ;; a second company is independent of the first
           [{:db/id "globex" :company/name "globex"}
            {:db/id "dee" :person/name "dee" :person/age 40 :person/employer "globex"}]]}))

(deftest nested-not-join-fidelity
  (check-fidelity
   {:case "nested-not-join"
    ;; people who have no unemployed friend - a not-join whose body is itself
    ;; negated, so membership flips on employers two hops away
    :query '[:find ?p
             :where
             [?p :person/name _]
             (not-join [?p]
                       [?p :person/friend ?f]
                       (not-join [?f]
                                 [?f :person/employer _]))]
    :txes [;; bob's only friend cy is unemployed, so bob drops out
           [{:db/id "acme" :company/name "acme"}
            {:db/id "ada" :person/name "ada"}
            {:db/id "cy" :person/name "cy"}
            {:db/id "bob" :person/name "bob" :person/friend "cy"}]
           ;; employing cy brings bob back
           [[:db/add [:person/name "cy"] :person/employer [:company/name "acme"]]]
           ;; and retracting it removes bob again
           [[:db/retract [:person/name "cy"] :person/employer [:company/name "acme"]]]
           ;; ada befriending cy drops ada too
           [[:db/add [:person/name "ada"] :person/friend [:person/name "cy"]]]
           ;; employing cy satisfies both ada and bob at once
           [[:db/add [:person/name "cy"] :person/employer [:company/name "acme"]]]]}))

(deftest or-join-fidelity
  (check-fidelity
   {:case "or-join"
    ;; tagged by either branch, so a person can appear under both tags at once
    :query '[:find ?p ?tag
             :where
             [?p :person/name _]
             (or-join [?p ?tag]
                      (and
                       [?p :person/age ?age]
                       [(> ?age 40)]
                       [(ground :senior) ?tag])
                      (and
                       [?p :person/employer ?c]
                       [?c :company/name "acme"]
                       [(ground :acme) ?tag]))]
    :txes [;; ada matches the age branch only
           [{:db/id "acme" :company/name "acme"}
            {:db/id "ada" :person/name "ada" :person/age 45}]
           ;; bob matches the employer branch only
           [{:db/id "bob" :person/name "bob" :person/age 30
             :person/employer [:company/name "acme"]}]
           ;; ada now matches both branches
           [[:db/add [:person/name "ada"] :person/employer [:company/name "acme"]]]
           ;; bob crosses the age boundary, so bob matches both too
           [[:db/add [:person/name "bob"] :person/age 50]]
           ;; a second employer is outside the acme branch
           [{:db/id "globex" :company/name "globex"}
            {:db/id "dee" :person/name "dee" :person/age 20
             :person/employer "globex"}]
           ;; losing the employer leaves ada on the age branch alone
           [[:db/retract [:person/name "ada"] :person/employer [:company/name "acme"]]]]}))

(deftest or-join-with-negation-fidelity
  (check-fidelity
   {:case "or-join-with-negation"
    ;; complementary branches: every person gets exactly one status, and the
    ;; negated branch has to retract in lockstep with the positive one
    :query '[:find ?p ?status
             :where
             [?p :person/name _]
             (or-join [?p ?status]
                      (and
                       [?p :person/employer _]
                       [(ground :employed) ?status])
                      (and
                       (not-join [?p]
                                 [?p :person/employer _])
                       [(ground :unemployed) ?status]))]
    :txes [[{:db/id "acme" :company/name "acme"}
            {:db/id "ada" :person/name "ada" :person/employer "acme"}
            {:db/id "bob" :person/name "bob"}]
           ;; bob flips from unemployed to employed
           [[:db/add [:person/name "bob"] :person/employer [:company/name "acme"]]]
           ;; ada flips the other way
           [[:db/retract [:person/name "ada"] :person/employer [:company/name "acme"]]]
           ;; a new person starts out on the negated branch
           [{:db/id "cy" :person/name "cy"}]
           ;; changing employer stays on the positive branch
           [{:db/id "globex" :company/name "globex"}
            [:db/add [:person/name "bob"] :person/employer "globex"]]]}))

(deftest nested-or-join-fidelity
  (check-fidelity
   {:case "nested-or-join"
    ;; an or-join branch containing another or-join: at acme directly, or
    ;; friends with someone who is at acme or over 60
    :query '[:find ?p
             :where
             [?p :person/name _]
             (or-join [?p]
                      (and
                       [?p :person/employer ?c]
                       [?c :company/name "acme"])
                      (and
                       [?p :person/friend ?f]
                       (or-join [?f]
                                (and
                                 [?f :person/employer ?c2]
                                 [?c2 :company/name "acme"])
                                (and
                                 [?f :person/age ?age]
                                 [(> ?age 60)]))))]
    :txes [;; ada qualifies directly, bob through ada
           [{:db/id "acme" :company/name "acme"}
            {:db/id "ada" :person/name "ada" :person/employer "acme"}
            {:db/id "bob" :person/name "bob" :person/friend "ada"}]
           ;; cy's friend dee satisfies neither inner branch yet
           [{:db/id "dee" :person/name "dee" :person/age 30}
            {:db/id "cy" :person/name "cy" :person/friend "dee"}]
           ;; aging dee past 60 pulls cy in through the inner or-join
           [[:db/add [:person/name "dee"] :person/age 61]]
           ;; ada leaving acme drops both ada and bob
           [[:db/retract [:person/name "ada"] :person/employer [:company/name "acme"]]]
           ;; dee joining acme keeps cy in via the other inner branch
           [[:db/add [:person/name "dee"] :person/employer [:company/name "acme"]]
            [:db/add [:person/name "dee"] :person/age 30]]]}))

(deftest aggregate-fidelity
  (check-fidelity
   {:case "aggregate-count"
    ;; headcount per company: groups appear, grow, shrink, and disappear
    :query '[:find ?c (count ?p)
             :where
             [?p :person/employer ?c]]
    :txes [[{:db/id "acme" :company/name "acme"}
            {:db/id "ada" :person/name "ada" :person/employer "acme"}
            {:db/id "bob" :person/name "bob" :person/employer "acme"}]
           ;; a second company forms its own group
           [{:db/id "globex" :company/name "globex"}
            {:db/id "cy" :person/name "cy" :person/employer "globex"}]
           ;; acme drops to one, globex is untouched
           [[:db/retract [:person/name "ada"] :person/employer [:company/name "acme"]]]
           ;; globex loses its only member, so the group disappears entirely
           [[:db/retract [:person/name "cy"] :person/employer [:company/name "globex"]]]
           ;; and comes back
           [[:db/add [:person/name "cy"] :person/employer [:company/name "globex"]]]]}))

(deftest aggregate-max-fidelity
  (check-fidelity
   {:case "aggregate-max"
    :query '[:find ?c (max ?age)
             :where
             [?p :person/employer ?c]
             [?p :person/age ?age]]
    :txes [[{:db/id "acme" :company/name "acme"}
            {:db/id "ada" :person/name "ada" :person/age 36 :person/employer "acme"}
            {:db/id "bob" :person/name "bob" :person/age 22 :person/employer "acme"}]
           ;; a younger hire does not move the maximum
           [{:db/id "kid" :person/name "kid" :person/age 19
             :person/employer [:company/name "acme"]}]
           ;; an older one does
           [{:db/id "dee" :person/name "dee" :person/age 51
             :person/employer [:company/name "acme"]}]
           ;; losing the oldest moves it back down
           [[:db/retract [:person/name "dee"] :person/employer [:company/name "acme"]]]
           ;; an age change moves it without any membership change
           [[:db/add [:person/name "ada"] :person/age 60]]]}))

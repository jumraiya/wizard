(ns wizard.circuit-test
  (:require [clojure.test :refer [deftest is testing]]
            [caudex.utils :as c.utils]
            #?(:clj [matcher-combinators.test])
            [wizard.circuit.state :as state]
            [wizard.circuit-impl-inline :as impl]
            [wizard.circuit-impl-inline-fns]
            [wizard.views :as v :include-macros true]
            [wizard.circuit-test-cases :as t])
  #?(:clj
     (:import
      (java.nio.file Files)
      (java.nio.file.attribute FileAttribute)))
  #?(:cljs (:require-macros [wizard.circuit-test :refer [gen-test-cases]])))

(defn- run-test-case [transact data]
  (doseq [{:keys [tx output]} data]
    (let [res (transact tx)]
      (when output
        (is (= res output))))))

#?(:clj
   (defn- temp-dir []
     (let [f (.toFile (Files/createTempDirectory
                       "wizard-circuit-test"
                       (make-array FileAttribute 0)))]
       (.deleteOnExit f)
       (.getAbsolutePath f))))

#?(:clj
   (defmacro gen-test-cases []
     (require 'caudex.circuit 'wizard.circuit-test-cases)
     (let [build-circuit (resolve 'caudex.circuit/build-circuit)
           cases @(resolve 'wizard.circuit-test-cases/test-cases)]
       `(do
          ~@(for [{:keys [case query rules data]} cases]
              (let [base (build-circuit query rules)
                    edn (clojure.edn/read-string
                         (pr-str (c.utils/circuit->edn base)))
                    test-name (symbol (str "test-" case))]
                `(deftest ~test-name
                   (println (str "Testing " ~case))
                   (let [circuit# (impl/edn->circuit ~edn)
                         c-state# (state/atom-state (c.utils/edn->circuit (quote ~edn)))]
                     (state/start-checkpoint! c-state#)
                     (run-test-case #(circuit# c-state# %) '~data)
                     (state/rollback-to-checkpoint! c-state#)
                     (run-test-case #(circuit# c-state# %) '~data)
                     (state/cleanup-checkpoint! c-state#)
                     (is (empty? (state/get-tx-since-checkpoint c-state#)))))))))))

#?(:clj
   (deftest run-test-cases
     ;; wizard.core and wizard.circuit.core are resolved here rather than
     ;; required above: shadow-cljs loads this namespace as the macro-ns for
     ;; the cljs build, and their jvm-only dependencies are not on that
     ;; classpath.
     (let [create-circuit (requiring-resolve 'wizard.core/create-circuit)
           transact-fn (requiring-resolve 'wizard.circuit.core/transact)
           get-query (requiring-resolve 'wizard.circuit.core/get-query)]
       (doseq [{:keys [case query rules data]} t/test-cases]
         (testing case
           (println (str "Testing " case))
           (let [circuit-impl (create-circuit {:id case
                                               :directory (temp-dir)
                                               :storage-type :wizard.storage/atom
                                               :query query
                                               :rules rules})
                 c-state (:circuit-state circuit-impl)
                 transact #(transact-fn circuit-impl %)]
             (is (= query (get-query circuit-impl)))
             (state/start-checkpoint! c-state)
             (run-test-case transact data)
             (state/rollback-to-checkpoint! c-state)
             (run-test-case transact data)
             (state/cleanup-checkpoint! c-state)
             (is (empty? (state/get-tx-since-checkpoint c-state))))))))
   :cljs
   (gen-test-cases))
